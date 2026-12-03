//! [G] Unknown-outcome bookkeeping and the net-delta hedger.
//!
//! Spec: engine-2.md §9.3-9.5, engine-3.md §4 (bookkeeping), §5 (hedger passes 1/2, quirks 5.3),
//! C3-1 (queued reconcile waiter makes `_lock_free` false -> "another leg is in flight"; the hedge is then
//! sent by the reconcile task's own `_maybe_hedge`), INDEX.md §4 hazard 4; tests.md §2.6.8.
//! Python: engine.py:1623-1829.
//!
//! `_hedge` uses `lock_free()` then the non-suspending `try_acquire()` with no await in between. Its
//! `send_taker` is NOT wrapped: an `Err` releases the lock and propagates (`?`). `exec_seq` is bumped when a
//! hedge send starts. Hedging runs while halted.

use super::execute::err_truthy;
use super::{Engine, PyResult, RECONCILE_CONFIRM_SEC};
use crate::clock;
use crate::logfmt::names::ENGINE;
use crate::pyfmt::{floor_step, or_f, truthy, PyArg};
use crate::sync::LockGuard;
use crate::venue::{SendResult, VenueId, VenueKind};
use crate::{log_error, log_info, log_warning};
use std::cmp::Ordering;
use std::rc::Rc;

/// Stable sort of the venues (Python `sorted(venues.values(), key=...)`, dict order Entropy, Hedge).
fn sorted_venues(mut keyed: Vec<(VenueId, bool, f64)>) -> Vec<VenueId> {
    keyed.sort_by(|a, b| match a.1.cmp(&b.1) {
        Ordering::Equal => a.2.partial_cmp(&b.2).unwrap_or(Ordering::Equal),
        o => o,
    });
    keyed.into_iter().map(|k| k.0).collect()
}

impl Engine {
    /// `_outcome_unknown()` = `bool(_unresolved_ts)`.
    pub fn outcome_unknown(&self) -> bool {
        self.st.borrow().unresolved_ts.iter().any(|t| t.is_some())
    }
    /// `_mark_unresolved(v, info, is_buy)` (engine.py:1630-1634): ts overwritten; append `(coi, is_buy)`
    /// if `info.coi` is Some.
    pub fn mark_unresolved(&self, v: VenueId, info: &SendResult, is_buy: bool) {
        let now = clock::now();
        let mut st = self.st.borrow_mut();
        st.unresolved_ts[v.idx()] = Some(now);
        if let Some(coi) = info.coi {
            st.unresolved_orders[v.idx()].push((coi, is_buy));
        }
    }
    /// `_clear_unresolved(v)`.
    pub fn clear_unresolved(&self, v: VenueId) {
        let mut st = self.st.borrow_mut();
        st.unresolved_ts[v.idx()] = None;
        st.unresolved_orders[v.idx()].clear();
    }
    /// `_apply_late_settlements(v, now)` (engine.py:1640-1667): one synchronous span; WARNING
    /// `[LATE SETTLE] %s coi %d %s: %s, filled %.6g (outcome was unknown)` even for f == 0;
    /// `last_traded_ts = now` (the caller's now).
    pub fn apply_late_settlements(&self, v: VenueId, now: f64) {
        let orders = self.st.borrow().unresolved_orders[v.idx()].clone();
        // `not hasattr(v, "late_settlement")` (HL): HL results never carry a coi, so `orders` is empty.
        if orders.is_empty() {
            return;
        }
        let venue = Rc::clone(self.v(v));
        let fee = venue.fee_bps() / 1e4;
        let mut left = Vec::new();
        for (coi, is_buy) in orders {
            let Some(info) = venue.late_settlement(coi) else {
                left.push((coi, is_buy));
                continue;
            };
            let f = or_f(Some(info.filled_base), 0.0);
            if f > 0.0 {
                let mid = venue.book().borrow().mid();
                let px = truthy(info.avg_px).or(truthy(mid)).unwrap_or(0.0);
                {
                    let mut st = self.st.borrow_mut();
                    let s = &mut st.v[v.idx()];
                    s.position += if is_buy { f } else { -f };
                    s.cash += if is_buy { -f * px * (1.0 + fee) } else { f * px * (1.0 - fee) };
                    s.volume_usd += f * px;
                }
                self.snap_position(v);
                self.st.borrow_mut().v[v.idx()].last_traded_ts = now; // REST may still lag this fill
            }
            log_warning!(
                ENGINE,
                "[LATE SETTLE] %s coi %d %s: %s, filled %.6g (outcome was unknown)",
                venue.name(),
                coi,
                if is_buy { "BUY" } else { "SELL" },
                info.status.as_str(),
                f
            );
        }
        if !left.is_empty() {
            self.st.borrow_mut().unresolved_orders[v.idx()] = left;
        } else {
            self.clear_unresolved(v);
        }
    }
    /// `_unknown_cleared_by_read(v, now)` (engine.py:1669-1678): HL True; Lighter after 90 s.
    pub fn unknown_cleared_by_read(&self, v: VenueId, now: f64) -> bool {
        let t = self.st.borrow().unresolved_ts[v.idx()];
        match t {
            None => true,
            Some(_) if self.v(v).kind() != VenueKind::Lighter => true,
            Some(t) => now - t >= RECONCILE_CONFIRM_SEC,
        }
    }
    /// `_maybe_hedge()` (engine.py:1680-1691): pending read or unknown outcome -> `_reconcile_evt.set()`.
    pub async fn maybe_hedge(self: &Rc<Self>) -> PyResult<()> {
        if self.cfg.borrow().lead_lag.enabled {
            return Ok(()); // lead-lag is directional by design: the follower leg is not hedged
        }
        if self.cfg.borrow().single_leg.enabled {
            return Ok(()); // naked by design (not the default setup)
        }
        let pending = self.st.borrow().reconcile_pending.iter().any(|p| p.is_some());
        if pending || self.outcome_unknown() {
            // reconcile decides first
            self.reconcile_evt.set();
            return Ok(());
        }
        let net = {
            let st = self.st.borrow();
            0.0 + st.v[0].position + st.v[1].position // sum() starts at int 0
        };
        if net.abs() > self.net_tol() {
            self.hedge_net(net).await?;
        }
        Ok(())
    }

    /// The send/settle part shared by both hedge passes (engine.py:1726-1760 / 1793-1827). The lock guard
    /// is held across the send and dropped at the end (Python `finally: lk.release()`).
    async fn hedge_send(&self, v: VenueId, is_sell: bool, qty: f64, limit: f64, reduce_only: bool, guard: LockGuard) -> PyResult<()> {
        let venue = Rc::clone(self.v(v));
        {
            let mut st = self.st.borrow_mut();
            st.hedges += 1;
            st.exec_seq += 1; // SHADOW mirror guard
        }
        self.record_send(v); // counts toward the budget, never blocked
        // PY-QUIRK: engine-3 §5.3 item 1 (send_taker is not wrapped; the guard releases on the way out)
        let info = venue.send_taker(!is_sell, qty, limit, reduce_only).await?;
        if err_truthy(&info) || info.unresolved {
            let what = if err_truthy(&info) { info.err.clone().unwrap_or_default() } else { "unresolved".to_string() };
            log_error!(ENGINE, "[HEDGE] %s: %s", venue.name(), what);
            if info.is_rate_limited_or_stream_down() {
                self.mark_limited(v, None, "rate limited");
            }
            if info.unresolved {
                // may have filled: no second hedge until reconcile confirms, and no last_traded_ts bump
                self.mark_unresolved(v, &info, !is_sell);
            } else {
                self.st.borrow_mut().v[v.idx()].last_traded_ts = clock::now();
            }
            self.reconcile_evt.set();
        } else {
            let fill = info.filled_base;
            self.st.borrow_mut().v[v.idx()].position += if is_sell { -fill } else { fill };
            self.snap_position(v);
            if fill != 0.0 {
                let px = or_f(info.avg_px, limit);
                let fee = venue.fee_bps() / 1e4;
                let mut st = self.st.borrow_mut();
                let s = &mut st.v[v.idx()];
                s.cash += if is_sell { fill * px * (1.0 - fee) } else { -fill * px * (1.0 + fee) };
                s.volume_usd += fill * px;
            }
            log_info!(ENGINE, "[HEDGE SETTLED] %s %s %.6g/%.6g", venue.name(), info.status.as_str(), fill, qty);
            self.st.borrow_mut().v[v.idx()].last_traded_ts = clock::now();
            if fill < qty - 1e-12 {
                self.reconcile_evt.set(); // residual: retry soon (review A7)
            }
        }
        drop(guard);
        Ok(())
    }

    /// `_hedge(net)` (engine.py:1693-1829) — named `hedge_net` (`hedge()` is the venue accessor): pass 1 reduce-only on the venue carrying the net (stable sort
    /// by `(limited, -pos*sgn)`), pass 2 split (sorted by `(limited, fee_bps)`), at most ONE send per call;
    /// uses `cfg.min_order_notional` (not `_min_notional`) for the notional check (Q-12).
    pub async fn hedge_net(self: &Rc<Self>, net: f64) -> PyResult<()> {
        let (slip, staleness, min_order_notional) = {
            let cfg = self.cfg.borrow();
            (cfg.hedge_slippage_bps / 1e4, cfg.staleness_sec, cfg.min_order_notional)
        };
        let is_sell = net > 0.0;
        let sgn = if net > 0.0 { 1.0 } else { -1.0 };
        let mut busy = false; // a venue that could reduce is mid-execution/mid-hedge
        let step = self.st.borrow().step;

        // ---- pass 1: reduce-only on the venue carrying the imbalance ----
        let order = sorted_venues(VenueId::ALL.iter().map(|&v| (v, self.venue_limited(v), -self.position(v) * sgn)).collect());
        for v in order {
            let venue = Rc::clone(self.v(v));
            let pos = self.position(v);
            if pos * sgn <= 0.0 {
                continue;
            }
            let down = self.st.borrow().venue_down[v.idx()].is_some();
            if down || !venue.book().borrow().is_fresh(staleness) {
                continue; // unreachable or blind: cannot hedge here
            }
            if !self.lock_free(v) {
                busy = true;
                continue;
            }
            let qty = floor_step(net.abs().min_py(pos.abs()), step);
            if qty < venue.min_base() {
                continue;
            }
            let r#ref = {
                let b = venue.book();
                let b = b.borrow();
                if is_sell {
                    b.best_bid()
                } else {
                    b.best_ask()
                }
            };
            let Some(rf) = r#ref else { continue };
            let limit = if is_sell { venue.px_round(rf * (1.0 - slip), false) } else { venue.px_round(rf * (1.0 + slip), true) };
            if qty * limit < min_order_notional.max_py(venue.min_quote()) {
                continue;
            }
            // verified free, no awaits since: fast path
            let Some(guard) = self.lock(v).try_acquire() else {
                // unreachable after lock_free() (porting invariant); behave like a busy lock
                busy = true;
                continue;
            };
            log_warning!(
                ENGINE,
                "[HEDGE] net %+.6g — %s %.6g on %s @%.6g",
                net,
                if is_sell { "SELL" } else { "BUY" },
                qty,
                venue.name(),
                limit
            );
            return self.hedge_send(v, is_sell, qty, limit, true, guard).await;
        }

        // ---- pass 2: the net is split across both legs: plain taker on one venue ----
        if busy || VenueId::ALL.iter().any(|&v| !self.lock_free(v)) {
            log_info!(ENGINE, "[HEDGE] net %+.6g — another leg is in flight, retry after it settles", net);
            self.reconcile_evt.set();
            return Ok(());
        }
        let qty = floor_step(net.abs(), step);
        let order = sorted_venues(VenueId::ALL.iter().map(|&v| (v, self.venue_limited(v), self.v(v).fee_bps())).collect());
        for v in order {
            let venue = Rc::clone(self.v(v));
            let down = self.st.borrow().venue_down[v.idx()].is_some();
            if down || !venue.book().borrow().is_fresh(staleness) {
                continue;
            }
            if !self.lock_free(v) || qty < venue.min_base() {
                continue;
            }
            let r#ref = {
                let b = venue.book();
                let b = b.borrow();
                if is_sell {
                    b.best_bid()
                } else {
                    b.best_ask()
                }
            };
            let Some(rf) = r#ref else { continue };
            let limit = if is_sell { venue.px_round(rf * (1.0 - slip), false) } else { venue.px_round(rf * (1.0 + slip), true) };
            if qty * limit < min_order_notional.max_py(venue.min_quote()) {
                continue;
            }
            let Some(guard) = self.lock(v).try_acquire() else { continue };
            log_warning!(
                ENGINE,
                "[HEDGE] net %+.6g split across both legs — %s %.6g on %s @%.6g (not reduce-only)",
                net,
                if is_sell { "SELL" } else { "BUY" },
                qty,
                venue.name(),
                limit
            );
            return self.hedge_send(v, is_sell, qty, limit, false, guard).await;
        }
        log_warning!(ENGINE, "[HEDGE] net %+.6g below hedgeable minimum — carrying (next reconcile retries)", PyArg::F(net));
        Ok(())
    }
}

/// Python `min(a, b)` / `max(a, b)` on floats (first argument wins ties and NaN comparisons).
trait PyMinMax {
    fn min_py(self, b: f64) -> f64;
    fn max_py(self, b: f64) -> f64;
}

impl PyMinMax for f64 {
    fn min_py(self, b: f64) -> f64 {
        if b < self {
            b
        } else {
            self
        }
    }
    fn max_py(self, b: f64) -> f64 {
        if b > self {
            b
        } else {
            self
        }
    }
}
