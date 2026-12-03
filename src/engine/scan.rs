//! [F] Strategy path: `_strategy_loop`, `_schedule_poke`, `_skiplog`, `_blocked`, `_evaluate`, `_scan`
//! (the 24-gate decision core) and its small helpers.
//!
//! Spec: engine-1.md §1.2-1.5, §3 (rate budget, limits, record_send), §6, §7.1-7.10 (gate table G1-G24,
//! arming rules, TP path, SEL), §12 quirks (Q-arm, Q-TP-log, Q-skiplog-global, Q-poke, ...), C1-1, C1-2;
//! engine-2.md §6.4 (TP callers); tests.md §2.6.2. Python: engine.py:46-99, 195-809.
//!
//! `_scan` is ONE synchronous span: no await, no yield (INDEX.md §2 invariant 1). It may log (`[TP]`,
//! skiplog, `[ORDER]`, `[LOTS]`) and save the lots file through `_lots_sync`. Several functions read the
//! clock independently (`is_fresh`, `top_quiet_sec`, `top_move_bps`, `_venue_limited`, `_venue_rate_ok`,
//! `_skiplog`); only arming, `_risk_snap`, `_risk_gate` and telemetry use the `now` passed in.
//!
//! `_evaluate` acquires both venue locks with the NON-suspending fast path right after `_scan` and spawns
//! `_execute_locked` as a NEW local task (keep the spawn: one loop turn of feed frames may run before the
//! first send, C1-1), then awaits its JoinHandle (= `asyncio.shield`).

use super::{Direction, Engine, EvalCtx, MARGIN_RX, POST_ONLY_RX, POST_ONLY_WHY, SKIPLOG_EVERY_SEC};
use crate::book::{plan_arb, ArbPlan, PlanParams, PlanReason, Side};
use crate::logfmt::names::ENGINE;
use crate::pyfmt::{pow10_neg, truthy, PyArg};
use crate::venue::{SendResult, VenueError, VenueId};
use crate::{log_exception, log_info, log_warning};
use std::rc::Rc;
use std::sync::OnceLock;

/// Python `int(s)` for one `H`/`M` field of a window spec, with CPython's ValueError text.
fn window_int(s: &str) -> Result<i64, String> {
    crate::pyfmt::py_int_parse(s).ok_or_else(|| format!("invalid literal for int() with base 10: {}", crate::pyfmt::repr_str(s)))
}

/// `a, b = seq` unpacking with CPython's ValueError texts.
fn unpack2<'a>(parts: &[&'a str]) -> Result<(&'a str, &'a str), String> {
    match parts.len() {
        2 => Ok((parts[0], parts[1])),
        n if n < 2 => Err(format!("not enough values to unpack (expected 2, got {n})")),
        _ => Err("too many values to unpack (expected 2)".to_string()),
    }
}

/// Minutes past midnight clamped into `u32`. Python keeps any int; since `0 <= m < 1440`, clamping a
/// negative bound to 0 (and a huge one to `u32::MAX`) keeps `a <= m < b` unchanged.
fn clamp_minutes(m: i64) -> u32 {
    m.clamp(0, u32::MAX as i64) as u32
}

/// `parse_windows(spec)` (engine.py:46-57): `"09:15-09:45,15:45-16:15"` -> minutes past midnight ET.
/// `""` -> `[]`. A malformed part is a Python `ValueError` (raised out of `Engine.__init__`).
pub fn parse_windows(spec: &str) -> Result<Vec<(u32, u32)>, String> {
    let mut out = Vec::new();
    for part in spec.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let ab: Vec<&str> = part.split('-').collect();
        let (a, b) = unpack2(&ab)?;
        let ha_ma: Vec<&str> = a.split(':').collect();
        let hb_mb: Vec<&str> = b.split(':').collect();
        // `map(int, ...)` converts every piece before the unpack checks the count
        let av: Vec<i64> = ha_ma.iter().map(|s| window_int(s)).collect::<Result<_, _>>()?;
        if av.len() != 2 {
            unpack2(&ha_ma)?;
        }
        let bv: Vec<i64> = hb_mb.iter().map(|s| window_int(s)).collect::<Result<_, _>>()?;
        if bv.len() != 2 {
            unpack2(&hb_mb)?;
        }
        out.push((clamp_minutes(av[0] * 60 + av[1]), clamp_minutes(bv[0] * 60 + bv[1])));
    }
    Ok(out)
}

/// `in_no_open_window(now, windows)` (engine.py:87-93): weekends False; `a <= m < b`. Uses
/// `clock::et_weekday_minute` (DST-aware).
pub fn in_no_open_window(now: f64, windows: &[(u32, u32)]) -> bool {
    if windows.is_empty() {
        return false; // same result; skips the tz conversion (default: no windows)
    }
    let (wd, m) = crate::clock::et_weekday_minute(now);
    if wd >= 5 {
        return false;
    }
    windows.iter().any(|&(a, b)| a <= m && m < b)
}

fn margin_rx() -> &'static regex::Regex {
    static RX: OnceLock<regex::Regex> = OnceLock::new();
    RX.get_or_init(|| regex::Regex::new(MARGIN_RX).expect("MARGIN_RX is a valid regex"))
}

/// `_is_margin_reject(info)` (engine.py:98-99): `MARGIN_RX` on `f"{err or ''} {status or ''}"`.
pub fn is_margin_reject(info: &SendResult) -> bool {
    let text = format!("{} {}", info.err.as_deref().unwrap_or(""), info.status);
    margin_rx().is_match(&text)
}

fn post_only_rx() -> &'static regex::Regex {
    static RX: OnceLock<regex::Regex> = OnceLock::new();
    RX.get_or_init(|| regex::Regex::new(POST_ONLY_RX).expect("POST_ONLY_RX is a valid regex"))
}

/// `_is_post_only_reject(info)`: `_POST_ONLY_RX.search(str(info.get("err") or ""))`.
pub fn is_post_only_reject(info: &SendResult) -> bool {
    post_only_rx().is_match(info.err.as_deref().unwrap_or(""))
}

/// The config fields `_scan` reads directly (copied once per direction; the midline task cannot run
/// inside the synchronous scan, so the values cannot change underneath).
struct ScanCfg {
    staleness_sec: f64,
    entropy_data_gap_sec: f64,
    hedge_data_gap_sec: f64,
    data_lag_sec: f64,
    hedge_quiet_sec: f64,
    io_momentum_sec: f64,
    io_momentum_bps: f64,
    premium_persist_sec: f64,
    edge_scale_full_bps: f64,
    close_bps_set: bool,
    no_loss_exit: bool,
}

impl ScanCfg {
    fn from(c: &crate::config::Config) -> Self {
        ScanCfg {
            staleness_sec: c.staleness_sec,
            entropy_data_gap_sec: c.entropy_data_gap_sec,
            hedge_data_gap_sec: c.hedge_data_gap_sec,
            data_lag_sec: c.data_lag_sec,
            hedge_quiet_sec: c.hedge_quiet_sec,
            io_momentum_sec: c.io_momentum_sec,
            io_momentum_bps: c.io_momentum_bps,
            premium_persist_sec: c.premium_persist_sec,
            edge_scale_full_bps: c.edge_scale_full_bps,
            close_bps_set: c.close_bps.is_some(),
            no_loss_exit: c.no_loss_exit,
        }
    }
}

impl Engine {
    /// `_venue_rate_ok(v)` (engine.py:203-209): prune `now - t > 60.0` (strict), `len < orders_per_min`.
    pub fn venue_rate_ok(&self, v: VenueId) -> bool {
        let now = crate::clock::now();
        let limit = self.v(v).orders_per_min() as usize;
        let mut st = self.st.borrow_mut();
        let dq = &mut st.sends[v.idx()];
        // PY-QUIRK: engine-1 §12 Q-rate-60s — a send exactly 60.0 s old still counts.
        while dq.front().is_some_and(|t| now - *t > 60.0) {
            dq.pop_front();
        }
        dq.len() < limit
    }

    /// `_venue_limited(v)` (engine.py:211-212).
    pub fn venue_limited(&self, v: VenueId) -> bool {
        crate::clock::now() < self.st.borrow().venue_limited_until[v.idx()]
    }

    /// `_limited_tag(v)`: "post_only" when the last pause was a post-only reject, else "http_429".
    pub fn limited_tag(&self, v: VenueId) -> &'static str {
        if self.st.borrow().venue_limited_why[v.idx()] == POST_ONLY_WHY {
            "post_only"
        } else {
            "http_429"
        }
    }

    /// `_mark_limited(v, sec=None, why="rate limited")`: pause + WARNING `[%s] %s — trading paused for %.0fs`.
    pub fn mark_limited(&self, v: VenueId, sec: Option<f64>, why: &str) {
        let pause = sec.unwrap_or_else(|| self.cfg.borrow().rate_limit_pause_sec);
        {
            let mut st = self.st.borrow_mut();
            st.venue_limited_until[v.idx()] = crate::clock::now() + pause;
            st.venue_limited_why[v.idx()] = why.to_string();
        }
        log_warning!(ENGINE, "[%s] %s — trading paused for %.0fs", self.v(v).name(), why, pause);
    }

    /// `_record_send(v)` (engine.py:219-220).
    pub fn record_send(&self, v: VenueId) {
        let now = crate::clock::now();
        self.st.borrow_mut().sends[v.idx()].push_back(now);
    }

    /// `_snap_position(v)` (engine.py:429-438): venue's OWN step `10.0 ** -size_decimals`.
    pub fn snap_position(&self, v: VenueId) {
        let step = pow10_neg(self.v(v).size_decimals() as i32);
        let mut st = self.st.borrow_mut();
        let p = st.v[v.idx()].position;
        if p != 0.0 && p.abs() < step / 2.0 {
            st.v[v.idx()].position = 0.0;
        }
    }

    /// `_strategy_loop()` (engine.py:497-508): wait `_update_evt`, clear, evaluate; exceptions ->
    /// `log.exception("evaluate failed")` (this also catches what escapes `_hedge` after an execution).
    pub async fn strategy_loop(self: &Rc<Self>) {
        while !self.stop.is_set() {
            self.update_evt.wait().await;
            self.update_evt.clear();
            if self.stop.is_set() {
                break;
            }
            if let Err(e) = self.evaluate().await {
                if e.class == "CancelledError" {
                    return; // `except CancelledError: raise`
                }
                log_exception!(ENGINE, e, "evaluate failed");
            }
        }
    }

    /// `_schedule_poke(delay)` (engine.py:510-521): monotonic clock, min 10 ms, keep an earlier poke
    /// within 20 ms, superseded timers NOT cancelled; the timer sets `poke_due = None` and `_update_evt`.
    pub fn schedule_poke(self: &Rc<Self>, delay: f64) {
        let now = crate::clock::mono();
        let due = now + if delay > 0.01 { delay } else { 0.01 }; // max(delay, 0.01)
        {
            let mut st = self.st.borrow_mut();
            if let Some(pd) = st.poke_due {
                if pd <= due + 0.02 {
                    return;
                }
            }
            st.poke_due = Some(due);
        }
        // PY-QUIRK: engine-1 §12 Q-poke — superseded timers are never cancelled.
        let eng = Rc::clone(self);
        tokio::task::spawn_local(async move {
            crate::sync::sleep(due - crate::clock::mono()).await;
            eng.st.borrow_mut().poke_due = None;
            eng.update_evt.set();
        });
    }

    /// `_skiplog(fmt, *args)` (engine.py:523-527): ONE global 2 s throttle for every skip message.
    #[allow(clippy::neg_cmp_op_on_partial_ord)] // Python `if now - last >= 2.0` (NaN never logs)
    pub fn skiplog(&self, fmt: &str, args: &[PyArg]) {
        let now = crate::clock::now();
        {
            let mut st = self.st.borrow_mut();
            // PY-QUIRK: engine-1 §12 Q-skiplog-global — one throttle shared by every skip message.
            if !(now - st.last_skiplog >= SKIPLOG_EVERY_SEC) {
                return;
            }
            st.last_skiplog = now;
        }
        crate::logfmt::emit(crate::logfmt::Level::Info, ENGINE, fmt, args);
    }

    /// `_blocked(buy, sell, dkey, reason, now, check)` (engine.py:529-544): telemetry only; additive fee
    /// test when `check`; exceptions -> DEBUG `telemetry block failed`.
    pub fn blocked(&self, buy: VenueId, sell: VenueId, dkey: Direction, reason: &str, now: f64, check: bool) {
        if self.telemetry.borrow().is_none() {
            return;
        }
        if check {
            let a = truthy(self.v(buy).book().borrow().best_ask());
            let b = truthy(self.v(sell).book().borrow().best_bid());
            let (a, b) = match (a, b) {
                (Some(a), Some(b)) => (a, b),
                _ => return,
            };
            // PY-QUIRK: engine-1 §12 Q-telemetry-additive — additive fee test (plan_arb is multiplicative).
            let edge = (b / a - 1.0) * 1e4 - self.v(buy).fee_bps() - self.v(sell).fee_bps();
            if edge < self.eff_threshold(buy, sell) {
                return;
            }
        }
        if let Some(t) = self.telemetry.borrow_mut().as_mut() {
            t.block(dkey.as_str(), reason, now);
        }
    }

    /// `_evaluate()` (engine.py:570-601): halted -> return; cooldown (poke + `cooldown` blocks, no disarm);
    /// `_scan(now)`; `sent` block (check=False); fast-path acquire Entropy then Hedge; spawn
    /// `_execute_locked` (tracked in `exec_tasks`) and await it. Builds the [`super::EvalCtx`].
    pub async fn evaluate(self: &Rc<Self>) -> super::PyResult<()> {
        let (halted, last_trade_ts, trigger) = {
            let st = self.st.borrow();
            (st.halted, st.last_trade_ts, st.last_frame)
        };
        if halted {
            return Ok(()); // no telemetry, no poke
        }
        if self.cfg.borrow().lead_lag.enabled {
            // Lead-lag owns the evaluation loop in this mode; the legacy 24-gate scan is never run.
            return self.ll_evaluate().await;
        }
        let (cooldown, single_leg) = {
            let cfg = self.cfg.borrow();
            (cfg.cooldown_sec, cfg.single_leg.enabled)
        };
        let now = crate::clock::now();
        if now - last_trade_ts < cooldown {
            // PY-QUIRK: engine-1 §12 Q-arm — the cooldown does not disarm.
            self.schedule_poke(cooldown - (now - last_trade_ts));
            for (b, s, d) in [
                (VenueId::Hedge, VenueId::Entropy, Direction::SellEntropy),
                (VenueId::Entropy, VenueId::Hedge, Direction::BuyEntropy),
            ] {
                self.blocked(b, s, d, "cooldown", now, true);
            }
            return Ok(());
        }
        if single_leg {
            // DEVIATION: single-leg mode is not ported (DESIGN §12.16); startup refuses it.
            return Ok(());
        }
        let (buy, sell, plan) = match self.scan(now) {
            None => return Ok(()),
            Some(best) => best,
        };
        let close_need = self.st.borrow().scan_need[Direction::of(sell).idx()];
        let ctx = EvalCtx { trigger, decided_ts: crate::clock::now(), close_need };
        self.blocked(buy, sell, Direction::of(sell), "sent", now, false);
        // `_scan` verified both locks free with no waiters and nothing ran since (no awaits): the fast path.
        // One global order (Entropy, then hedge).
        let g_e = self.lock(VenueId::Entropy).try_acquire().expect("entropy lock free after _scan (no await since)");
        let g_h = self.lock(VenueId::Hedge).try_acquire().expect("hedge lock free after _scan (no await since)");
        // guards handed over in (buy, sell) order; execute_locked releases buy then sell
        let guards = if buy == VenueId::Entropy { (g_e, g_h) } else { (g_h, g_e) };
        // run as a NEW task (engine-1 C1-1): a shutdown cancels this await, never the execution itself
        let (tx, rx) = tokio::sync::oneshot::channel::<super::PyResult<()>>();
        let eng = Rc::clone(self);
        let handle = tokio::task::spawn_local(async move {
            let r = eng.execute_locked(buy, sell, plan, guards, ctx).await;
            let _ = tx.send(r);
        });
        {
            let mut tasks = self.exec_tasks.borrow_mut();
            tasks.retain(|h| !h.is_finished()); // `add_done_callback(_exec_tasks.discard)`
            tasks.push(handle);
        }
        // `await asyncio.shield(t)`
        let r = match rx.await {
            Ok(r) => r,
            // the execution task was cancelled (runtime teardown): CancelledError propagates in Python
            Err(_) => Err(VenueError::new("CancelledError", "")),
        };
        self.exec_tasks.borrow_mut().retain(|h| !h.is_finished());
        r
    }

    /// `_scan(now)` (engine.py:624-809). Returns `(buy, sell, plan)` of the best direction or None.
    pub fn scan(self: &Rc<Self>, now: f64) -> Option<(VenueId, VenueId, ArbPlan)> {
        let mut best: Option<(VenueId, VenueId, ArbPlan)> = None;
        self.st.borrow_mut().scan_need = [None, None];
        let no_trade = self.st.borrow().no_trade_windows.clone();
        if in_no_open_window(now, &no_trade) {
            // US cash open: no new slice of any kind (opening or closing)
            if !self.st.borrow().no_trade_logged {
                let spec = self.cfg.borrow().no_trade_windows_et.clone();
                log_info!(ENGINE, "US open no-trade window (ET %s): paused", spec);
                self.st.borrow_mut().no_trade_logged = true;
            }
            self.st.borrow_mut().armed = [None, None];
            return None;
        }
        self.st.borrow_mut().no_trade_logged = false;
        for dkey in Direction::ORDER {
            let (buy, sell) = dkey.legs();
            if let Some(plan) = self.scan_direction(buy, sell, dkey, now) {
                // SEL: strict `>` — a tie keeps sell_entropy (evaluated first)
                let better = match &best {
                    None => true,
                    Some((_, _, b)) => plan.exp_edge_usd() > b.exp_edge_usd(),
                };
                if better {
                    best = Some((buy, sell, plan));
                }
            }
        }
        best
    }

    /// One direction of `_scan` (engine.py:640-808): gates G1-G24 in exact order. `None` = `continue`.
    fn scan_direction(self: &Rc<Self>, buy: VenueId, sell: VenueId, dkey: Direction, now: f64) -> Option<ArbPlan> {
        let cfg = ScanCfg::from(&self.cfg.borrow());
        let di = dkey.idx();
        let dk = dkey.as_str();
        // G1: both books fresh
        {
            let bb = self.v(buy).book();
            let sb = self.v(sell).book();
            if !(bb.borrow().is_fresh(cfg.staleness_sec) && sb.borrow().is_fresh(cfg.staleness_sec)) {
                return None;
            }
        }
        // G1b: the socket being alive is not the data being recent — a stalled or backlogged
        // feed shows a phantom edge; the Entropy leg fills at the real price and the hedge misses
        for v in [buy, sell] {
            let gap = if v == VenueId::Entropy { cfg.entropy_data_gap_sec } else { cfg.hedge_data_gap_sec };
            let (ok, age, lag) = {
                let b = self.v(v).book();
                let b = b.borrow();
                (b.data_fresh(gap, cfg.data_lag_sec), now - b.last_update_ts, b.lag_sec)
            };
            if !ok {
                self.skiplog(
                    "%s deferred: %s book data is old (last update %.1fs ago, arrival lag %.2fs)",
                    &[PyArg::from(dk), PyArg::from(self.vname(v)), PyArg::F(age), PyArg::F(lag)],
                );
                self.blocked(buy, sell, dkey, "data_stale", now, true);
                return None;
            }
        }
        // G2: both venues ready to trade (Lighter: account stream ready)
        if !(self.v(buy).ready_to_trade() && self.v(sell).ready_to_trade()) {
            return None;
        }
        // G3: a venue in outage pauses the (only) pair
        if self.st.borrow().venue_down.iter().any(|d| d.is_some()) {
            return None;
        }
        // G4: net delta
        let net = {
            let st = self.st.borrow();
            0.0 + st.v[0].position + st.v[1].position
        };
        if net.abs() > self.trade_net_tol() {
            self.skiplog("%s deferred: net delta not hedged yet", &[PyArg::from(dk)]);
            self.blocked(buy, sell, dkey, "net_delta", now, true);
            return None;
        }
        // G5: a Lighter read waits for confirmation
        if self.st.borrow().reconcile_pending.iter().any(|p| p.is_some()) {
            self.skiplog("%s deferred: a position read waits for confirmation", &[PyArg::from(dk)]);
            self.blocked(buy, sell, dkey, "position_read", now, true);
            return None;
        }
        // G6: an order's outcome is unknown
        if self.st.borrow().unresolved_ts.iter().any(|t| t.is_some()) {
            self.skiplog("%s deferred: an order's outcome is unknown", &[PyArg::from(dk)]);
            self.blocked(buy, sell, dkey, "unknown_outcome", now, true);
            return None;
        }
        // G7: both venue locks free (unlocked AND no live waiter)
        if !(self.lock_free(buy) && self.lock_free(sell)) {
            self.blocked(buy, sell, dkey, "busy", now, true);
            return None;
        }
        // G8: reactive 429 exclusion
        if self.venue_limited(buy) || self.venue_limited(sell) {
            let lim = if self.venue_limited(buy) { buy } else { sell };
            let tag = self.limited_tag(lim);
            self.blocked(buy, sell, dkey, tag, now, true);
            return None;
        }
        // G9: proactive order budget (short-circuit: the sell deque is pruned only if buy passed)
        if !(self.venue_rate_ok(buy) && self.venue_rate_ok(sell)) {
            self.skiplog("%s deferred: venue order budget exhausted", &[PyArg::from(dk)]);
            self.blocked(buy, sell, dkey, "rate_budget", now, true);
            return None;
        }
        // G10: never refire into books that predate the venue's own last trade
        {
            let bu = self.v(buy).book().borrow().last_update_ts;
            let su = self.v(sell).book().borrow().last_update_ts;
            let (bt, stt) = {
                let st = self.st.borrow();
                (st.v[buy.idx()].last_traded_ts, st.v[sell.idx()].last_traded_ts)
            };
            if bu <= bt || su <= stt {
                self.blocked(buy, sell, dkey, "book_not_updated", now, true);
                return None;
            }
        }
        // G11: cold midline -> closes only
        if self.midline_cold() && !self.reduces_entropy(buy, sell) {
            let n = self.st.borrow().prem_hist.len();
            self.skiplog("%s deferred: midline window has %d/60 minutes", &[PyArg::from(dk), PyArg::from(n)]);
            self.st.borrow_mut().armed[di] = None;
            self.blocked(buy, sell, dkey, "midline_cold", now, true);
            return None;
        }
        // G11b: opening pause after repeated hedge misses or a fast Lighter market; closes still run
        if !self.reduces_entropy(buy, sell) && self.openings_paused(now) {
            let left = self.st.borrow().open_pause_until - now;
            self.skiplog("%s deferred: openings paused (%.0fs left)", &[PyArg::from(dk), PyArg::F(left)]);
            self.st.borrow_mut().armed[di] = None;
            self.blocked(buy, sell, dkey, "open_pause", now, true);
            return None;
        }
        // G11c: startup fee guard (configured taker_fee_bps < live exchange fee); closes still run
        if !self.reduces_entropy(buy, sell) && self.st.borrow().fee_guard_block_opens {
            self.skiplog("%s deferred: fee guard active (configured fee < live fee)", &[PyArg::from(dk)]);
            self.st.borrow_mut().armed[di] = None;
            self.blocked(buy, sell, dkey, "fee_guard", now, true);
            return None;
        }
        // G12: order size
        let mut order_usd = self.order_notional(buy, sell, now);
        if order_usd <= 0.0 {
            self.st.borrow_mut().armed[di] = None;
            self.blocked(buy, sell, dkey, "no_size", now, true);
            return None;
        }
        let (mut plan, reason) = self.plan(buy, sell, order_usd);
        let mut edge_present = reason.edge_present();
        let mut tp_plan = false;
        // TP candidate: left-to-right short-circuit
        if !edge_present && reason != PlanReason::EmptyBook && self.tp_active(buy, sell) && !self.opposite_adds(buy, sell, order_usd) {
            // no band signal, but lots may already hold take_profit_bps of real profit
            let (cand, _) = self.plan_tp(buy, sell, order_usd);
            let cand = match cand {
                Some(c) => self.no_loss_cap(buy, sell, c, dkey, true),
                None => None,
            };
            if let Some(c) = cand {
                plan = Some(c);
                edge_present = true;
                tp_plan = true;
            }
        }
        // G13: the hedge just moved — the Entropy quote is the stale one
        let hedge_v = if sell == VenueId::Entropy { buy } else { sell };
        if edge_present && self.v(hedge_v).book().borrow().top_quiet_sec() < cfg.hedge_quiet_sec {
            // DEVIATION: no disarm here — quiet and persistence run side by side, not one after the other
            let q = self.v(hedge_v).book().borrow().top_quiet_sec(); // second clock read, like Python
            self.schedule_poke(cfg.hedge_quiet_sec - q);
            self.blocked(buy, sell, dkey, "hedge_quiet", now, true);
            return None;
        }
        // G14
        if !edge_present {
            self.st.borrow_mut().armed[di] = None;
            return None;
        }
        // G15: Entropy quote already running toward the hedge
        if cfg.io_momentum_sec > 0.0 {
            let ent_is_sell = sell == VenueId::Entropy;
            let mv = {
                let eb = self.entropy().book();
                let eb = eb.borrow();
                if ent_is_sell {
                    eb.top_move_bps(Side::Bid, cfg.io_momentum_sec)
                } else {
                    -eb.top_move_bps(Side::Ask, cfg.io_momentum_sec)
                }
            };
            if mv < -cfg.io_momentum_bps {
                self.st.borrow_mut().armed[di] = None;
                self.skiplog(
                    "%s deferred: Entropy quote moved %.1fbps toward the hedge in %.1fs",
                    &[PyArg::from(dk), PyArg::F(-mv), PyArg::F(cfg.io_momentum_sec)],
                );
                self.schedule_poke(0.25);
                self.blocked(buy, sell, dkey, "entropy_momentum", now, true);
                return None;
            }
        }
        // G16/G17: premium persistence
        let armed = self.st.borrow().armed[di];
        match armed {
            None => {
                self.st.borrow_mut().armed[di] = Some(now);
                self.schedule_poke(cfg.premium_persist_sec);
                self.blocked(buy, sell, dkey, "persist", now, true);
                return None;
            }
            Some(a) => {
                if now - a < cfg.premium_persist_sec {
                    self.schedule_poke(cfg.premium_persist_sec - (now - a));
                    self.blocked(buy, sell, dkey, "persist", now, true);
                    return None;
                }
            }
        }
        // G18: the edge is "present" but below the minimums (stays armed)
        let mut plan = match plan {
            None => {
                self.blocked(buy, sell, dkey, "no_plan", now, true);
                return None;
            }
            Some(p) => p,
        };
        // G19: edge scaling (NOT USED BY the default setup)
        if cfg.edge_scale_full_bps > 0.0 && !self.reduces_entropy(buy, sell) {
            let thr = self.eff_threshold(buy, sell);
            let scaled = self.edge_scaled_usd(&plan, order_usd, thr);
            if scaled < plan.buy_notional {
                order_usd = scaled;
                plan = self.plan(buy, sell, order_usd).0?;
            }
        }
        let planner = |eng: &Self, cap: f64| -> Option<ArbPlan> {
            if tp_plan {
                eng.plan_tp(buy, sell, cap).0
            } else {
                eng.plan(buy, sell, cap).0
            }
        };
        // G20: no-open window (NOT USED BY the default setup: no windows)
        let no_open = self.st.borrow().no_open_windows.clone();
        if in_no_open_window(now, &no_open) {
            // "reducing" here ignores dust, unlike _reduces_entropy
            let epos = self.position(VenueId::Entropy);
            let reduces = (sell == VenueId::Entropy && epos > 0.0) || (buy == VenueId::Entropy && epos < 0.0);
            if !reduces {
                if !self.st.borrow().window_logged {
                    let spec = self.cfg.borrow().no_open_windows_et.clone();
                    log_info!(ENGINE, "US open/close window (ET %s): no new positions, closing only", spec);
                    self.st.borrow_mut().window_logged = true;
                }
                return None;
            }
            let close_cap = epos.abs() * plan.buy_limit;
            if close_cap < plan.buy_notional {
                let cap = if close_cap < order_usd { close_cap } else { order_usd };
                plan = planner(self, cap)?;
            }
        } else {
            self.st.borrow_mut().window_logged = false;
        }
        // G21: close_bps cap (NOT USED BY the default setup) + fee guard close-only cap
        if (cfg.close_bps_set || self.st.borrow().fee_guard_block_opens) && self.reduces_entropy(buy, sell) {
            let epos = self.position(VenueId::Entropy);
            let close_cap = epos.abs() * plan.buy_limit;
            if close_cap < plan.buy_notional {
                let cap = if close_cap < order_usd { close_cap } else { order_usd };
                plan = planner(self, cap)?;
            }
        }
        // G22: position caps
        let headroom = self.headroom(buy, sell, plan.buy_limit);
        if headroom < plan.buy_notional {
            // PY-QUIRK: engine-1 §12 Q-TP-replan / Q-headroom-px — no re-check against headroom.
            let cap = if headroom < order_usd { headroom } else { order_usd };
            match planner(self, cap) {
                Some(p) => plan = p,
                None => {
                    let h = if headroom > 0.0 { headroom } else { 0.0 };
                    self.skiplog("%s blocked by position caps (headroom $%.0f)", &[PyArg::from(dk), PyArg::F(h)]);
                    self.blocked(buy, sell, dkey, "caps", now, true);
                    return None;
                }
            }
        }
        // G23: no-loss (dust is never held hostage)
        if cfg.no_loss_exit
            && self.reduces_entropy(buy, sell)
            && self.position(VenueId::Entropy).abs() * plan.buy_limit >= self.st.borrow().min_notional
        {
            plan = match self.no_loss_cap(buy, sell, plan, dkey, tp_plan) {
                Some(p) => p,
                None => {
                    self.blocked(buy, sell, dkey, "no_loss", now, true);
                    return None;
                }
            };
            // `_scan_need[dkey]`: a take-profit close's send bounds keep max(exit_min_edge, take_profit)
            // (its `[TP]` line is logged by `_execute` once it is sent)
            self.st.borrow_mut().scan_need[di] = if tp_plan { Some(self.tp_close_need()) } else { None };
        }
        // G24: risk gate
        if let Some(why) = self.risk_gate(buy, sell, &plan, now) {
            self.skiplog("%s blocked by risk gate: %s", &[PyArg::from(dk), PyArg::from(why)]);
            self.blocked(buy, sell, dkey, "risk_gate", now, true);
            return None;
        }
        Some(plan)
    }

    /// Start (or extend) the opening pause; logs only when a pause begins.
    pub fn open_pause_start(&self, now: f64, why: &str) {
        let secs = self.cfg.borrow().open_pause_sec;
        let mut st = self.st.borrow_mut();
        let was_paused = now < st.open_pause_until;
        st.open_pause_until = st.open_pause_until.max(now + secs);
        drop(st);
        if !was_paused {
            log_warning!(ENGINE, "[PAUSE] openings paused for %.0fs: %s (closes still run)", secs, why);
        }
    }

    /// Count a first-attempt hedge miss; `open_pause_misses` of them within the window start a pause.
    pub fn note_hedge_miss(&self, now: f64) {
        let (n_max, window) = {
            let c = self.cfg.borrow();
            (c.open_pause_misses, c.open_pause_miss_window_sec)
        };
        if n_max <= 0 {
            return;
        }
        let n = {
            let mut st = self.st.borrow_mut();
            st.hedge_miss_ts.push_back(now);
            while st.hedge_miss_ts.front().is_some_and(|t| now - *t > window) {
                st.hedge_miss_ts.pop_front();
            }
            st.hedge_miss_ts.len() as i64
        };
        if n >= n_max {
            self.open_pause_start(now, &format!("{n} hedge misses in {window:.0}s"));
        }
    }

    /// True while the opening pause runs; also starts one when the Lighter mid ranged more than
    /// `open_pause_range_bps` over the last `open_pause_range_sec` (top history, at most 200 top changes:
    /// in a very busy book it covers less time and gives a lower bound of the range).
    pub fn openings_paused(&self, now: f64) -> bool {
        let (range_bps, range_sec) = {
            let c = self.cfg.borrow();
            (c.open_pause_range_bps, c.open_pause_range_sec)
        };
        if range_bps > 0.0 {
            let (lo, hi) = {
                let b = self.v(VenueId::Hedge).book();
                let b = b.borrow();
                let mut lo = f64::INFINITY;
                let mut hi = f64::NEG_INFINITY;
                for &(ts, bid, ask) in b.top_hist.iter().rev() {
                    if now - ts > range_sec {
                        break;
                    }
                    let mid = (bid + ask) / 2.0;
                    lo = lo.min(mid);
                    hi = hi.max(mid);
                }
                (lo, hi)
            };
            if lo > 0.0 && lo.is_finite() && hi.is_finite() {
                let r = (hi / lo - 1.0) * 1e4;
                if r > range_bps {
                    self.open_pause_start(now, &format!("LIGHTER mid ranged {r:.0} bps in {range_sec:.0}s"));
                }
            }
        }
        now < self.st.borrow().open_pause_until
    }

    /// `_reduces_entropy(buy, sell)` (engine.py:440-450): no Entropy mid -> True even for dust (quirk).
    pub fn reduces_entropy(&self, buy: VenueId, sell: VenueId) -> bool {
        let ent_is_sell = sell == VenueId::Entropy;
        let ent_is_buy = buy == VenueId::Entropy;
        let pos = self.position(VenueId::Entropy);
        if !((ent_is_sell && pos > 0.0) || (ent_is_buy && pos < 0.0)) {
            return false;
        }
        let px = self.entropy().book().borrow().mid();
        match truthy(px) {
            Some(px) => pos.abs() * px >= self.st.borrow().min_notional,
            // PY-QUIRK: engine-1 §12 Q-reduces-nomid
            None => true,
        }
    }

    /// `_headroom(buy, sell, ref_px)` (engine.py:452-455): both venues valued at `ref_px` (= plan.buy_limit).
    pub fn headroom(&self, buy: VenueId, sell: VenueId, ref_px: f64) -> f64 {
        let st = self.st.borrow();
        let hb = st.v[buy.idx()].cap_usd - st.v[buy.idx()].position * ref_px;
        let hs = st.v[sell.idx()].cap_usd + st.v[sell.idx()].position * ref_px;
        if hs < hb {
            hs
        } else {
            hb
        }
    }

    /// `plan_arb` keyword arguments shared by `_plan` / `_plan_tp`.
    fn plan_params(&self, buy: VenueId, sell: VenueId, threshold_bps: f64, cap_notional: f64) -> PlanParams {
        let take_fraction = self.cfg.borrow().take_fraction;
        let st = self.st.borrow();
        PlanParams {
            threshold_bps,
            buy_fee_bps: self.v(buy).fee_bps(),
            sell_fee_bps: self.v(sell).fee_bps(),
            take_fraction,
            cap_notional,
            min_base: st.min_base,
            min_notional: st.min_notional,
            size_step: st.step,
        }
    }

    /// `_plan(buy, sell, cap_notional)` (engine.py:457-467).
    pub fn plan(&self, buy: VenueId, sell: VenueId, cap_notional: f64) -> (Option<ArbPlan>, PlanReason) {
        let thr = self.eff_threshold(buy, sell);
        let p = self.plan_params(buy, sell, thr, cap_notional);
        let bb = self.v(buy).book();
        let sb = self.v(sell).book();
        let r = plan_arb(&bb.borrow(), &sb.borrow(), &p);
        r
    }

    /// `_plan_tp(...)` (engine.py:469-477): threshold `-1e6`.
    pub fn plan_tp(&self, buy: VenueId, sell: VenueId, cap_notional: f64) -> (Option<ArbPlan>, PlanReason) {
        let p = self.plan_params(buy, sell, -1e6, cap_notional);
        let bb = self.v(buy).book();
        let sb = self.v(sell).book();
        let r = plan_arb(&bb.borrow(), &sb.borrow(), &p);
        r
    }

    /// `_opposite_adds(buy, sell, order_usd)` (engine.py:479-488): sizes the opposite with THIS order_usd.
    pub fn opposite_adds(&self, buy: VenueId, sell: VenueId, order_usd: f64) -> bool {
        let (ob, os) = (sell, buy);
        if self.reduces_entropy(ob, os) {
            return false;
        }
        // PY-QUIRK: engine-1 §12 Q-opposite-size
        let (plan, reason) = self.plan(ob, os, order_usd);
        plan.is_some() && reason != PlanReason::NoEdge && reason != PlanReason::EmptyBook
    }

    /// `_tp_active(buy, sell)` (engine.py:490-493).
    pub fn tp_active(&self, buy: VenueId, sell: VenueId) -> bool {
        let (nl, tp) = {
            let cfg = self.cfg.borrow();
            (cfg.no_loss_exit, cfg.take_profit_bps)
        };
        nl && tp > 0.0 && !self.st.borrow().lots.is_empty() && self.reduces_entropy(buy, sell)
    }
}
