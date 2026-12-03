//! [G] Position reconcile, the Lighter 90 s confirmation state machine, venue outage handling, resume.
//!
//! Spec: engine-3.md §6 (reconcile positions/venue/chain_confirmed/loop, state machines 6.3 + 6.5),
//! §8 (halt/resume), C3-1, C3-5; engine-2.md §9.3; tests.md §2.6.9, §2.6.10. Python: engine.py:1836-1991.
//!
//! `_reconcile_venue` takes its venue lock with the SUSPENDING `acquire().await` (it queues behind an
//! execution). Strict mode (startup) turns a fetch error into
//! `RuntimeError("[NAME] cannot fetch starting position: {e!r}")`. Adoption bumps `exec_seq`.
//! SHADOW: positions are also overwritten by the mirror (shadow.rs), which clears `reconcile_pending`.
//! SHADOW (DESIGN §12.22): a NON-strict pass never compares, adopts or opens the Lighter confirmation
//! window; it reads both positions exactly like this pass (same tasks, locks, grace/probe filter, outage
//! bookkeeping) and then runs the mirror sync (`Engine::shadow_reconcile_pass` in shadow.rs).

use super::{Engine, PendingRead, PyErr, PyResult, RECONCILE_CONFIRM_SEC, RECONCILE_GRACE_SEC};
use crate::clock;
use crate::logfmt::names::ENGINE;
use crate::pyfmt::{truthy, PyArg};
use crate::venue::{VenueId, VenueKind};
use crate::{log_critical, log_exception, log_info, log_warning};
use std::rc::Rc;

impl Engine {
    /// `_reconcile_positions(hedge, strict)` (engine.py:1847-1867): grace filter (`<= 5.0`), probe throttle
    /// for DOWN venues, concurrent `_reconcile_venue`s (Entropy, Hedge order), first error re-raised,
    /// then `_maybe_hedge()` when `hedge`. Returns early WITHOUT hedging when no venue qualifies.
    pub async fn reconcile_positions(self: &Rc<Self>, hedge: bool, strict: bool) -> PyResult<()> {
        if self.mode.is_shadow() {
            if self.cfg.borrow().lead_lag.enabled {
                // Lead-lag runs standalone in --shadow: the mirror/startup reconcile must not copy the
                // live bot's (chain) account state into the simulated positions. This includes the
                // STRICT startup pass, which otherwise bypasses the non-strict guard below and leaves
                // `st.v[i].position` non-zero, pinning the shadow's headroom shut.
                return Ok(());
            }
            if !strict {
                // DEVIATION: DESIGN §12.22 — the shadow's simulated positions are not on the exchange, so a
                // chain/local comparison would adopt the live bot's positions piecemeal (HL at once, Lighter
                // after the 90 s window) and hedge the difference. SHADOW runs the mirror sync instead.
                return self.shadow_reconcile_pass(hedge).await;
            }
        }
        let vs = self.reconcile_targets(clock::now());
        if vs.is_empty() {
            return Ok(()); // PY-QUIRK: engine-3 §19 item 6 (no _maybe_hedge when every venue is in grace)
        }
        let got = self.gather_venues(&vs, move |me, v| async move { me.reconcile_venue(v, strict).await }).await;
        for r in got {
            r?; // strict startup: fail loudly (first failing venue in order); C3-5
        }
        if hedge {
            self.maybe_hedge().await?;
        }
        Ok(())
    }

    /// The venue filter of `_reconcile_positions` (engine.py:1850-1858): skip a venue that traded within
    /// the grace period (`<= 5.0`) and a DOWN venue before its probe time. Entropy, Hedge order.
    pub(crate) fn reconcile_targets(&self, now: f64) -> Vec<VenueId> {
        let st = self.st.borrow();
        VenueId::ALL
            .iter()
            .copied()
            .filter(|v| {
                let i = v.idx();
                if now - st.v[i].last_traded_ts <= RECONCILE_GRACE_SEC {
                    return false; // just traded: chain read would be stale
                }
                if st.venue_down[i].is_some() && now < st.venue_probe_at[i] {
                    return false; // down venue: probe only every venue_probe_sec
                }
                true
            })
            .collect()
    }

    /// `asyncio.gather(*(f(v) for v in vs), return_exceptions=True)`: one result per venue, in `vs` order.
    pub(crate) async fn gather_venues<T, F, Fut>(self: &Rc<Self>, vs: &[VenueId], f: F) -> Vec<PyResult<T>>
    where
        T: 'static,
        F: Fn(Rc<Engine>, VenueId) -> Fut,
        Fut: std::future::Future<Output = PyResult<T>> + 'static,
    {
        // asyncio.gather(..., return_exceptions=True): each `_reconcile_venue` is wrapped in a NEW task, so it
        // starts only after every task that was already runnable (e.g. a strategy pass woken by a book frame
        // in the same loop turn takes the venue locks first and trades; the reads queue behind it). Polling
        // the futures inline (join_all) took the locks before such a task ran (review G, finding G-1).
        // Cancelling the gather (shutdown abort) cancels the children: abort-on-drop guard.
        struct AbortOnDrop<T>(Vec<tokio::task::JoinHandle<PyResult<T>>>);
        impl<T> Drop for AbortOnDrop<T> {
            fn drop(&mut self) {
                for h in &self.0 {
                    h.abort();
                }
            }
        }
        let mut children = AbortOnDrop(
            vs.iter()
                .map(|&v| tokio::task::spawn_local(f(Rc::clone(self), v)))
                .collect(),
        );
        let mut got: Vec<PyResult<T>> = Vec::with_capacity(children.0.len());
        for h in children.0.iter_mut() {
            got.push(match h.await {
                Ok(r) => r,
                Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                Err(_) => Err(PyErr::new("CancelledError", "")),
            });
        }
        drop(children);
        got
    }

    /// `_reconcile_venue(v, strict)` (engine.py:1869-1931): all log lines of engine-3.md §17 (API unreachable
    /// CRITICAL on the 3rd failure, recovered, starting position, dust, `reconcile: chain`).
    pub async fn reconcile_venue(self: &Rc<Self>, v: VenueId, strict: bool) -> PyResult<()> {
        let _guard = self.lock(v).acquire().await; // SUSPENDS behind an execution
        let venue = Rc::clone(self.v(v));
        let i = v.idx();
        let now = clock::now();
        if now - self.st.borrow().v[i].last_traded_ts <= RECONCILE_GRACE_SEC {
            return Ok(()); // traded while waiting for the lock
        }
        self.apply_late_settlements(v, now);
        let r = match venue.fetch_position().await {
            Ok(r) => r,
            Err(e) => {
                if strict {
                    return Err(PyErr::runtime(format!("[{}] cannot fetch starting position: {}", venue.name(), e.py_repr())));
                }
                self.note_position_fetch_failed(v, &e, now);
                return Ok(());
            }
        };
        self.note_position_fetch_ok(v, now);
        let (tol, min_notional) = (self.cfg.borrow().net_tolerance_base, self.st.borrow().min_notional);
        let local = self.st.borrow().v[i].position;
        let delta = r - local;
        if delta.abs() <= tol {
            self.st.borrow_mut().reconcile_pending[i] = None;
            if self.unknown_cleared_by_read(v, now) {
                self.clear_unresolved(v); // the unknown send did not fill
            }
        } else {
            if !strict && !self.chain_confirmed(v, r, now) {
                return Ok(());
            }
            self.clear_unresolved(v); // adopting the exchange's view
        }
        if delta.abs() > 1e-12 {
            if strict {
                log_info!(ENGINE, "[%s] starting position from chain: %+.6g", venue.name(), r);
            } else if delta.abs() > tol {
                let px = venue.book().borrow().mid();
                match truthy(px) {
                    Some(px) if delta.abs() * px < min_notional => {
                        // dust below the exchange minimum: adopt quietly (no alert)
                        log_info!(
                            ENGINE,
                            "[%s] dust on the exchange: %+.6g vs local %+.6g (below the $%g minimum) — adopted",
                            venue.name(),
                            r,
                            local,
                            min_notional
                        );
                    }
                    _ => {
                        log_warning!(ENGINE, "[%s] reconcile: chain %+.6g vs local %+.6g — adopting chain", venue.name(), r, local);
                    }
                }
            }
            let mid = venue.book().borrow().mid();
            let mut st = self.st.borrow_mut();
            if let Some(mid) = mid {
                st.v[i].cash -= delta * mid;
            }
            st.v[i].position = r;
            st.exec_seq += 1; // SHADOW mirror guard
        }
        if self.cfg.borrow().lead_lag.enabled && !self.mode.is_shadow() {
            self.ll_on_reconcile(v, r);
        }
        Ok(())
    }

    /// The failure branch of `_reconcile_venue` (engine.py:1885-1897): the exchange is unreachable (e.g.
    /// scheduled maintenance): count, set the probe time, pause trading on the 3rd consecutive failure.
    pub(crate) fn note_position_fetch_failed(&self, v: VenueId, e: &crate::venue::VenueError, now: f64) {
        let venue = self.v(v);
        let i = v.idx();
        let probe = self.cfg.borrow().venue_probe_sec;
        let (n, was_down) = {
            let mut st = self.st.borrow_mut();
            st.venue_fetch_fails[i] += 1;
            st.venue_probe_at[i] = now + probe;
            (st.venue_fetch_fails[i], st.venue_down[i].is_some())
        };
        if n >= 3 && !was_down {
            self.st.borrow_mut().venue_down[i] = Some(now);
            log_critical!(
                ENGINE,
                "[%s] API unreachable (%d attempts) — trading PAUSED; probing every %.0fs until it recovers",
                venue.name(),
                n,
                probe
            );
        } else if !was_down {
            log_warning!(ENGINE, "[%s] position fetch failed (%d): %r", venue.name(), n, PyArg::Repr(e.py_repr()));
        }
    }

    /// The success prologue of `_reconcile_venue` (engine.py:1898-1902): end an outage, reset the count.
    pub(crate) fn note_position_fetch_ok(&self, v: VenueId, now: f64) {
        let i = v.idx();
        let down_since = self.st.borrow_mut().venue_down[i].take();
        if let Some(since) = down_since {
            log_warning!(ENGINE, "[%s] API recovered after %.0fs outage — trading RESUMED", self.v(v).name(), now - since);
            self.update_evt.set();
        }
        self.st.borrow_mut().venue_fetch_fails[i] = 0;
    }

    /// `_chain_confirmed(v, r, now)` (engine.py:1933-1956): HL True; Lighter pending window (exact float
    /// equality on `last_traded_ts`).
    pub fn chain_confirmed(&self, v: VenueId, r: f64, now: f64) -> bool {
        let venue = self.v(v);
        if venue.kind() != VenueKind::Lighter {
            return true;
        }
        let tol = self.cfg.borrow().net_tolerance_base;
        let i = v.idx();
        let (p, last_traded, local) = {
            let st = self.st.borrow();
            (st.reconcile_pending[i], st.v[i].last_traded_ts, st.v[i].position)
        };
        let restart = match p {
            None => true,
            // PY-QUIRK: engine-3 §19 item 9 (exact float equality on last_traded_ts)
            Some(p) => (p.chain - r).abs() > tol || p.last_traded_ts != last_traded,
        };
        if restart {
            self.st.borrow_mut().reconcile_pending[i] = Some(PendingRead { chain: r, first_seen: now, last_traded_ts: last_traded });
            // worded so the alert service does not push it (only a confirmed adoption is news)
            log_warning!(
                ENGINE,
                "[%s] position read %+.6g vs local %+.6g — not adopted yet (Lighter reads can lag); re-checking, new slices paused",
                venue.name(),
                r,
                local
            );
            return false;
        }
        let Some(p) = p else { return false };
        if now - p.first_seen < RECONCILE_CONFIRM_SEC {
            return false;
        }
        self.st.borrow_mut().reconcile_pending[i] = None;
        log_warning!(ENGINE, "[%s] position read %+.6g held for %.0fs — confirmed", venue.name(), r, now - p.first_seen);
        true
    }

    /// `_reconcile_loop()` (engine.py:1958-1974): wait event or `reconcile_sec`; on event clear + sleep
    /// 5.5 s; `log.exception("reconcile failed")` on errors.
    pub async fn reconcile_loop(self: &Rc<Self>) {
        while !self.stop.is_set() {
            let secs = self.cfg.borrow().reconcile_sec;
            if self.reconcile_evt.wait_timeout(secs).await {
                self.reconcile_evt.clear();
                crate::sync::sleep(RECONCILE_GRACE_SEC + 0.5).await;
            }
            if self.stop.is_set() {
                break;
            }
            if let Err(e) = self.reconcile_positions(true, false).await {
                log_exception!(ENGINE, e, "reconcile failed");
            }
        }
    }

    /// `maybe_resume(now=None)` (engine.py:1976-1991): WARNING `[RESUME] ...`; resets arming and the
    /// one-leg window, NOT `consec_errors`.
    pub fn maybe_resume(&self, now: Option<f64>) -> bool {
        let now = truthy(now).unwrap_or_else(clock::now);
        {
            let mut st = self.st.borrow_mut();
            let due = match truthy(st.resume_at) {
                Some(t) => st.halted && now >= t,
                None => false,
            };
            if !due {
                return false;
            }
            st.halted = false;
            st.resume_at = None;
            st.one_leg_ts.clear();
            st.armed = [None, None];
            // PY-QUIRK: engine-3 §19 item 2 (consec_errors is not reset)
        }
        let mins = self.cfg.borrow().halt_resume_sec / 60.0;
        log_warning!(
            ENGINE,
            "[RESUME] one-leg halt expired after %.0f min — trading again (one-leg counter reset) / 停机冷却结束，自动恢复交易",
            mins
        );
        self.update_evt.set();
        true
    }
}
