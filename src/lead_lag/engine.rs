//! Runtime bridge: `impl Engine` methods that drive the lead-lag strategy.
//!
//! Concurrency contract: every method follows the engine rules (single thread, `RefCell` borrows never
//! live across an `.await`; the venue lock of the follower is taken through [`crate::sync::AsyncLock`]).

use std::rc::Rc;

use crate::clock;
use crate::config::LeadLagConf;
use crate::engine::{scan, Engine, PyResult};
use crate::logfmt::names::ENGINE;
use crate::venue::{SendResult, VenueId};
use crate::{log_critical, log_error, log_info, log_warning};

use super::cost::{self, CostParams};
use super::signal::{self, EntryCtx, EntryOutcome};
use super::state::{self, ActivePosition, LeadLagState, TradeRow};
use super::{
    BookSample, ExitReason, LeadLagPlan, LeaderMode, MarkState, PriceSource, SkipReason,
};

impl Engine {
    /// Copy of the lead-lag config (cheap enough per book frame; keeps borrows short).
    pub fn ll_conf(&self) -> LeadLagConf {
        self.cfg.borrow().lead_lag.clone()
    }

    /// Feed callback hook: record one BBO sample with optional exchange timestamp (ms).
    /// Synchronous (called from the feeds' notify).
    pub fn ll_on_book_stamp(&self, venue: VenueId, recv_ts: f64, ex_ts_ms: Option<i64>) {
        let cfg = self.cfg.borrow();
        if !cfg.lead_lag.enabled {
            return;
        }
        let sample = {
            let b = self.v(venue).book();
            let b = b.borrow();
            BookSample::from_book(&b, recv_ts, ex_ts_ms)
        };
        let Some(sample) = sample else { return };
        let settled = {
            let mut ll = self.ll.borrow_mut();
            let settled = ll.estimator.on_book(venue, sample, &cfg.lead_lag);
            ll.last_book_ts = recv_ts;
            settled
        };
        drop(cfg);
        for row in &settled {
            state::append_event(&self.paths.ll_events_csv, row);
        }
    }

    /// Convenience wrapper when no exchange timestamp is supplied (tests / legacy callers).
    pub fn ll_on_book_update(&self, venue: VenueId, now: f64) {
        self.ll_on_book_stamp(venue, now, None);
    }

    fn ll_skiplog(&self, what: &str, reason: SkipReason) {
        self.skiplog(
            "[LL] %s skipped: %s",
            &[
                crate::pyfmt::PyArg::from(what),
                crate::pyfmt::PyArg::from(reason.as_str()),
            ],
        );
    }

    /// Startup: restore the persisted position and print the banner.
    pub async fn ll_init(self: &Rc<Self>) {
        let cfg = self.ll_conf();
        let restored = LeadLagState::load(&self.paths.ll_state_json);
        if restored.is_some() {
            log_warning!(
                ENGINE,
                "[LL] restored an active position from %s",
                self.paths.ll_state_json.display().to_string()
            );
        }
        {
            let mut ll = self.ll.borrow_mut();
            // The empirical hit-rate model charges the follower's taker fees.
            ll.estimator.set_fee_bps(
                self.v(VenueId::Entropy).fee_bps(),
                self.v(VenueId::Hedge).fee_bps(),
            );
            ll.pos = restored;
            // Basis seed from the recorded minutes (`premium_mean_bps`), if the file is present.
            if let Some(b) = read_seed_premium(&self.paths.midline_seed_csv) {
                ll.estimator.seed_basis(b, clock::now());
                log_info!(
                    ENGINE,
                    "[LL] structural basis seeded %.2f bps from %s",
                    b,
                    self.paths.midline_seed_csv.display().to_string()
                );
            }
        }
        log_warning!(
            ENGINE,
            "[LL] LEAD-LAG enabled: mode=%s price=%s leader freeze %s; follower-only directional orders, leader is never traded",
            cfg.leader_mode.as_str(),
            cfg.price_source.as_str(),
            if self.mode.is_shadow() { "shadow-simulation" } else { "live" }
        );
    }

    fn ll_leader_follower(&self, leader: VenueId) -> VenueId {
        leader.other()
    }

    fn ll_venue_name(&self, v: VenueId) -> String {
        self.v(v).name().to_string()
    }

    /// One evaluation pass. Called from `Engine::evaluate` when `lead_lag.enabled`.
    #[allow(clippy::neg_cmp_op_on_partial_ord)] // NaN prices must never satisfy an entry gate
    pub async fn ll_evaluate(self: &Rc<Self>) -> PyResult<()> {
        let cfg = self.ll_conf();
        if !cfg.enabled {
            return Ok(());
        }
        let now = clock::now();
        {
            let mut ll = self.ll.borrow_mut();
            ll.roll_day(now);
        }

        if self.ll.borrow().pos.is_some() {
            return self.ll_evaluate_exit(&cfg, now).await;
        }

        // ---- entry path -------------------------------------------------------------------------
        let (blocked, halted, cooldown) = {
            let ll = self.ll.borrow();
            (
                ll.entries_halted(now),
                ll.halted,
                now < ll.cooldown_until || now < ll.post_trade_until,
            )
        };
        if halted {
            self.ll.borrow_mut().armed = None;
            self.ll_skiplog("entry", SkipReason::Halted);
            return Ok(());
        }
        if self.st.borrow().fee_guard_block_opens {
            self.ll.borrow_mut().armed = None;
            self.ll_skiplog("entry", SkipReason::FeeGuard);
            return Ok(());
        }
        if cooldown || blocked {
            // Any early skip must clear a stale arm timestamp, otherwise an old armed_since can satisfy
            // the persistence window on the next eligible tick without a continuous signal.
            self.ll.borrow_mut().armed = None;
            self.ll_skiplog("entry", SkipReason::Cooldown);
            // Poll at the end of the cooldown, not every signal_persist_sec for up to loss_cooldown_sec.
            let until = {
                let ll = self.ll.borrow();
                ll.cooldown_until.max(ll.post_trade_until)
            };
            if until > now {
                self.schedule_poke((until - now).max(0.1));
            }
            return Ok(());
        }
        // Engine-wide safety gates shared with the legacy engine. Drop the `st` borrow before logging:
        // `skiplog` itself takes `st`.
        let (venue_down, unknown_outcome) = {
            let st = self.st.borrow();
            (
                st.venue_down.iter().any(|d| d.is_some()),
                st.unresolved_ts.iter().any(|t| t.is_some())
                    || st.reconcile_pending.iter().any(|p| p.is_some()),
            )
        };
        if venue_down {
            self.ll.borrow_mut().armed = None;
            self.ll_skiplog("entry", SkipReason::VenueDown);
            return Ok(());
        }
        if unknown_outcome {
            self.ll.borrow_mut().armed = None;
            self.ll_skiplog("entry", SkipReason::UnknownOutcome);
            return Ok(());
        }
        // Design §4.3 gates: US open/close windows and the venue's own readiness.
        {
            let (no_open, no_trade) = {
                let st = self.st.borrow();
                (st.no_open_windows.clone(), st.no_trade_windows.clone())
            };
            if scan::in_no_open_window(now, &no_trade) || scan::in_no_open_window(now, &no_open) {
                self.ll.borrow_mut().armed = None;
                self.ll_skiplog("entry", SkipReason::Window);
                return Ok(());
            }
        }
        let (leader, snap) = {
            let mut ll = self.ll.borrow_mut();
            // Throttled: a full refresh is O(grid x samples) and used to run on every entry evaluation.
            ll.estimator.maybe_refresh(&cfg, now);
            let prev = ll.estimator.stats.leader;
            let chosen = ll.estimator.choose_leader(&cfg, prev);
            (chosen, ll.estimator.stats)
        };
        let Some(leader) = leader else {
            self.ll.borrow_mut().armed = None;
            self.ll_skiplog("entry", SkipReason::NoLeader);
            return Ok(());
        };
        let follower = self.ll_leader_follower(leader);
        if !self.v(follower).ready_to_trade() {
            self.ll.borrow_mut().armed = None;
            self.ll_skiplog("entry", SkipReason::VenueDown);
            return Ok(());
        }
        let source = PriceSource::parse(&cfg.price_source);
        let (leader_sample, leader_prev) = {
            let ll = self.ll.borrow();
            let ls = ll.estimator.latest(leader);
            let prev = ls.and_then(|s| ll.estimator.price_at(leader, s.ts - cfg.impulse_window_sec, source));
            (ls, prev)
        };
        let (Some(leader_sample), Some(leader_prev)) = (leader_sample, leader_prev) else {
            self.ll.borrow_mut().armed = None;
            self.ll_skiplog("entry", SkipReason::NoImpulse);
            return Ok(());
        };
        let leader_px = leader_sample.px(source);
        let leader_ts = leader_sample.ts;
        let now_imp = leader_ts - cfg.impulse_window_sec;
        if !(leader_prev > 0.0) {
            self.ll.borrow_mut().armed = None;
            return Ok(());
        }
        let raw_delta = (leader_px / leader_prev - 1.0) * 1e4;
        if raw_delta == 0.0 {
            self.ll.borrow_mut().armed = None;
            self.ll_skiplog("entry", SkipReason::NoImpulse);
            return Ok(());
        }
        let side = if raw_delta > 0.0 { 1 } else { -1 };
        let leader_delta = raw_delta * side as f64;

        // Follower move over the same exchange-time window and the leader retrace from its extreme.
        let (follower_sample, follower_prev, extreme) = {
            let ll = self.ll.borrow();
            (
                ll.estimator.latest(follower),
                ll.estimator.price_at(follower, now_imp, source),
                ll.estimator
                    .extreme_in(leader, now_imp, leader_ts, source, side == 1),
            )
        };
        let (Some(follower_sample), Some(follower_prev)) = (follower_sample, follower_prev) else {
            self.ll.borrow_mut().armed = None;
            self.ll_skiplog("entry", SkipReason::NoImpulse);
            return Ok(());
        };
        let follower_now = follower_sample.px(source);
        if !(follower_prev > 0.0) {
            self.ll.borrow_mut().armed = None;
            return Ok(());
        }
        let follower_delta = (follower_now / follower_prev - 1.0) * 1e4 * side as f64;
        let retrace = match extreme {
            Some(x) if leader_prev > 0.0 => {
                if side == 1 {
                    (x - leader_px).max(0.0) / leader_prev * 1e4
                } else {
                    (leader_px - x).max(0.0) / leader_prev * 1e4
                }
            }
            _ => 0.0,
        };
        let disloc = {
            let ll = self.ll.borrow();
            ll.estimator.disloc_bps(leader, side)
        };
        let Some(disloc) = disloc else {
            self.ll.borrow_mut().armed = None;
            self.ll_skiplog("entry", SkipReason::LowDislocation);
            return Ok(());
        };
        // Background volatility from the full stats window (NOT a std over the last impulse window:
        // that makes a single jump's Z-score identically 1.0, see `estimator::vol_scaled`).
        let vol_lead = match leader {
            VenueId::Entropy => snap.vol_entropy_bps,
            VenueId::Hedge => snap.vol_hedge_bps,
        };
        let empirical_ok = if cfg.require_empirical_edge {
            let ll = self.ll.borrow();
            ll.estimator.direction_ok(&cfg, leader)
        } else {
            true // explicit opt-out: statistics are still computed and logged, but do not block
        };

        // Book health and spreads.
        let (staleness, egap, hgap, dlag) = {
            let c = self.cfg.borrow();
            (
                c.staleness_sec,
                c.entropy_data_gap_sec,
                c.hedge_data_gap_sec,
                c.data_lag_sec,
            )
        };
        let (leader_fresh, leader_spread, follower_fresh, follower_spread) = {
            let lb = self.v(leader).book();
            let lb = lb.borrow();
            let fb = self.v(follower).book();
            let fb = fb.borrow();
            let lg = if leader == VenueId::Entropy {
                egap
            } else {
                hgap
            };
            let fg = if follower == VenueId::Entropy {
                egap
            } else {
                hgap
            };
            let leader_ex_ok = match leader_sample.ex_ts {
                Some(ex) if cfg.max_leader_ex_age_ms > 0.0 => {
                    (now - ex) * 1000.0 <= cfg.max_leader_ex_age_ms
                }
                _ => true,
            };
            let follower_ex_ok = match follower_sample.ex_ts {
                Some(ex) if cfg.max_follower_ex_age_ms > 0.0 => {
                    (now - ex) * 1000.0 <= cfg.max_follower_ex_age_ms
                }
                _ => true,
            };
            (
                lb.is_fresh(staleness) && lb.data_fresh(lg, dlag) && leader_ex_ok,
                lb.mid()
                    .map(|m| (lb.best_ask().unwrap_or(m) - lb.best_bid().unwrap_or(m)) / m * 1e4)
                    .unwrap_or(1e9),
                fb.is_fresh(staleness) && fb.data_fresh(fg, dlag) && follower_ex_ok,
                fb.mid()
                    .map(|m| (fb.best_ask().unwrap_or(m) - fb.best_bid().unwrap_or(m)) / m * 1e4)
                    .unwrap_or(1e9),
            )
        };
        let (exec_latency_sec, catchup_lag_sec, eff_beta) = {
            let ll = self.ll.borrow();
            (
                ll.estimator.exec_latency_sec(leader, &cfg),
                ll.estimator.catchup_lag_sec(leader, &cfg),
                ll.estimator.effective_beta(leader, &cfg),
            )
        };
        let expected_remaining_move_bps = eff_beta * disloc;
        let min_required_move_bps = follower_spread
            + 2.0 * self.v(follower).fee_bps()
            + cfg.latency_slip_buffer_bps
            + cfg.min_net_edge_bps;
        let ctx = EntryCtx {
            leader_delta_bps: leader_delta,
            vol_lead_bps: vol_lead,
            leader_retrace_bps: retrace,
            follower_delta_bps: follower_delta,
            disloc_bps: disloc,
            leader_spread_bps: leader_spread,
            follower_spread_bps: follower_spread,
            leader_fresh,
            follower_fresh,
            empirical_ok,
            catchup_lag_sec,
            exec_latency_sec,
            expected_remaining_move_bps,
            min_required_move_bps,
        };
        let armed = self.ll.borrow().armed;
        let armed_since = armed.filter(|(_, s)| *s == side).map(|(t, _)| t);
        let outcome = signal::evaluate_entry(&cfg, &ctx, now, armed_since);
        match outcome {
            EntryOutcome::Skip(r) => {
                self.ll.borrow_mut().armed = None;
                self.ll_skiplog("entry", r);
                return Ok(());
            }
            EntryOutcome::Arm => {
                if armed_since.is_none() {
                    self.ll.borrow_mut().armed = Some((now, side));
                }
                // Wake when the persistence window is satisfied, not a fixed 20 ms poll.
                let elapsed = armed_since.map(|a| now - a).unwrap_or(0.0);
                self.schedule_poke((cfg.signal_persist_sec - elapsed).max(0.01));
                return Ok(());
            }
            EntryOutcome::Go => {
                self.ll.borrow_mut().armed = None;
            }
        }

        // ---- sizing + cost -----------------------------------------------------------------------
        let (asks, bids, step, min_base, min_quote) = {
            let b = self.v(follower).book();
            let b = b.borrow();
            let step = crate::pyfmt::pow10_neg(self.v(follower).size_decimals() as i32);
            (
                b.sorted_asks(),
                b.sorted_bids(),
                step,
                self.v(follower).min_base(),
                self.v(follower).min_quote(),
            )
        };
        let mid = {
            let b = self.v(follower).book();
            let b = b.borrow();
            b.mid().unwrap_or(0.0)
        };
        let (pos_usd, cap_usd) = {
            let st = self.st.borrow();
            (
                st.v[follower.idx()].position.abs() * mid,
                st.v[follower.idx()].cap_usd,
            )
        };
        if cfg.max_position_usd <= 0.0 {
            self.ll_skiplog("entry", SkipReason::BelowMinNotional);
            return Ok(());
        }
        let headroom = (cfg.max_position_usd - pos_usd).max(0.0);
        let cap = if cap_usd > 0.0 {
            cap_usd.min(cfg.max_order_notional_usd)
        } else {
            cfg.max_order_notional_usd
        };
        let notional_cap = cap.min(headroom);
        if notional_cap <= 0.0 {
            self.ll_skiplog("entry", SkipReason::BelowMinNotional);
            return Ok(());
        }
        if !self.lock_free(follower) {
            self.ll_skiplog("entry", SkipReason::Busy);
            return Ok(());
        }
        if self.venue_limited(follower) {
            self.ll_skiplog("entry", SkipReason::RateLimited);
            return Ok(());
        }
        if !self.venue_rate_ok(follower) {
            self.ll_skiplog("entry", SkipReason::RateLimited);
            return Ok(());
        }
        let follower_venue = self.v(follower);
        let px_round = |px: f64, up: bool| follower_venue.px_round(px, up);
        let min_notional = self.st.borrow().min_notional.max(min_quote);
        let params = CostParams {
            cfg: &cfg,
            side,
            asks: &asks,
            bids: &bids,
            entry_fee_bps: self.v(follower).fee_bps(),
            exit_fee_bps: self.v(follower).fee_bps(),
            beta: eff_beta,
            disloc_bps: disloc,
            notional_cap,
            size_step: step,
            min_base,
            min_notional,
            px_round: &px_round,
        };
        let (plan, why) = cost::plan_lead_lag(&params);
        let Some(plan) = plan else {
            self.ll_skiplog("entry", why);
            return Ok(());
        };
        if self.cfg.borrow().risk.enabled {
            let block = if now < self.st.borrow().risk_block_until {
                Some("cooling down after an automatic reduce".to_string())
            } else {
                self.risk_gate_leg(follower, side as f64 * plan.qty, plan.limit_px, now)
            };
            if let Some(block) = block {
                log_info!(
                    ENGINE,
                    "[LL] risk gate blocked entry on %s: %s",
                    self.ll_venue_name(follower),
                    block
                );
                self.ll_skiplog("entry", SkipReason::RiskGate);
                return Ok(());
            }
        }
        self.ll_execute_entry(&cfg, leader, follower, side, &plan, leader_delta, disloc, now)
            .await
    }

    /// Evaluate and, when needed, execute one exit.
    async fn ll_evaluate_exit(self: &Rc<Self>, cfg: &LeadLagConf, now: f64) -> PyResult<()> {
        let Some(pos) = self.ll.borrow().pos.clone() else {
            return Ok(());
        };
        let source = PriceSource::parse(&cfg.price_source);
        let (leader_px, leader_last_ts) = {
            let ll = self.ll.borrow();
            (
                ll.estimator.latest(pos.leader).map(|s| s.px(source)),
                ll.estimator.latest(pos.leader).map(|s| s.ts),
            )
        };
        let leader_px = leader_px.unwrap_or(pos.leader_entry_mid);
        let (leader_book_fresh, follower_book_fresh) = {
            let lb = self.v(pos.leader).book();
            let lb = lb.borrow();
            let fb = self.v(pos.follower).book();
            let fb = fb.borrow();
            (
                lb.is_fresh(cfg.leader_stale_exit_sec),
                fb.is_fresh(self.cfg.borrow().staleness_sec),
            )
        };
        let leader_seen_sec = leader_last_ts.map(|t| now - t).unwrap_or(f64::INFINITY);
        let leader_stale = !leader_book_fresh || leader_seen_sec > cfg.leader_stale_exit_sec;

        let (bids, asks) = {
            let b = self.v(pos.follower).book();
            let b = b.borrow();
            (b.sorted_bids(), b.sorted_asks())
        };
        let mark_net = cost::mark_net_bps(
            pos.side,
            pos.entry_px,
            pos.qty,
            pos.entry_fee_bps,
            self.v(pos.follower).fee_bps(),
            &bids,
            &asks,
        );
        let disloc = {
            let ll = self.ll.borrow();
            ll.estimator.disloc_bps(pos.leader, pos.side).unwrap_or(0.0)
        };
        let leader_pnl = if pos.entry_px > 0.0 && pos.leader_entry_mid > 0.0 {
            pos.side as f64 * (leader_px / pos.leader_entry_mid - 1.0) * 1e4
        } else {
            0.0
        };
        let peak = if pos.side == 1 {
            pos.leader_peak_mid.max(leader_px)
        } else if pos.leader_peak_mid > 0.0 {
            pos.leader_peak_mid.min(leader_px)
        } else {
            leader_px
        };
        let retrace = if pos.leader_entry_mid > 0.0 {
            if pos.side == 1 {
                (peak - leader_px).max(0.0) / pos.leader_entry_mid * 1e4
            } else {
                (leader_px - peak).max(0.0) / pos.leader_entry_mid * 1e4
            }
        } else {
            0.0
        };
        let risk_hard = self.ll_risk_hard(pos.follower, now);
        let peak_mark = pos.peak_mark_net_bps.max(mark_net);
        let (force_flatten, daily_stop_hit) = {
            let mut ll = self.ll.borrow_mut();
            if let Some(p) = ll.pos.as_mut() {
                p.leader_peak_mid = peak;
                p.peak_mark_net_bps = peak_mark;
                // `last_exit_attempt_ts` is only updated when an order is actually attempted.
            }
            // Track the unrealized PnL for the daily kill switch (realized + unrealized).
            let unreal = pos.qty * pos.entry_px * mark_net / 1e4;
            ll.daily_unrealized_pnl = unreal;
            if ll.daily_realized_pnl + unreal <= -cfg.daily_loss_stop_usd {
                ll.halted = true;
                // Keep flattening even if the mark bounces back above the stop while retrying.
                ll.force_flatten = true;
                (ll.force_flatten, true)
            } else {
                (ll.force_flatten, false)
            }
        };
        let m = MarkState {
            now,
            hold_sec: (now - pos.entry_ts).max(0.0),
            mark_net_bps: mark_net,
            disloc_bps: disloc,
            leader_pnl_bps: leader_pnl,
            leader_retrace_bps: retrace,
            leader_stale: leader_stale && follower_book_fresh,
            emergency: force_flatten || daily_stop_hit,
            risk_hard,
            expected_move_bps: pos.expected_move_bps,
        };
        let reason = signal::evaluate_exit(cfg, &pos, &m);
        if let Some(reason) = reason {
            // A failed or partial close retries on the `exit_retry_sec` cadence. Without this guard a hot
            // book re-enters this branch on every frame, inflating `exit_attempts` (and the exponential
            // slippage ladder) far faster than intended; the scheduled poke is the retry wake-up.
            if pos.last_exit_attempt_ts > 0.0
                && now >= pos.last_exit_attempt_ts
                && now - pos.last_exit_attempt_ts < cfg.exit_retry_sec
            {
                self.schedule_poke(cfg.exit_retry_sec - (now - pos.last_exit_attempt_ts));
                return Ok(());
            }
            log_info!(
                ENGINE,
                "[LL-EXIT] %s reason=%s mark %.2fbps disloc %.2fbps leader %.2fbps hold %.2fs",
                self.ll_venue_name(pos.follower),
                reason.as_str(),
                mark_net,
                disloc,
                leader_pnl,
                m.hold_sec
            );
            self.ll_execute_exit(cfg, reason, now).await?;
        } else {
            // A quiet book must still wake the exit checks: otherwise LeaderStale / TimeoutExit are only
            // observed on the next unrelated book frame (which may never come while the leader is dark).
            let hold_left =
                signal::effective_max_hold_sec(cfg, pos.tau_at_entry_sec) - m.hold_sec;
            let mut delay = cfg.exit_retry_sec.max(0.1).min(hold_left.max(0.01));
            if leader_seen_sec.is_finite() {
                let stale_left = cfg.leader_stale_exit_sec - leader_seen_sec;
                delay = delay.min(stale_left.max(0.01));
            }
            self.schedule_poke(delay);
        }
        Ok(())
    }

    fn ll_risk_hard(&self, follower: VenueId, now: f64) -> bool {
        let (enabled, hard) = {
            let c = self.cfg.borrow();
            (c.risk.enabled, c.risk.hard_distance)
        };
        if !enabled {
            return false;
        }
        match self.risk_snap(follower, now) {
            Some(s) => crate::risk::leg_distance(&s.leg) < hard,
            None => false,
        }
    }

    #[allow(clippy::neg_cmp_op_on_partial_ord)] // a NaN fill price is not a valid fill
    async fn ll_execute_entry(
        self: &Rc<Self>,
        cfg: &LeadLagConf,
        leader: VenueId,
        follower: VenueId,
        side: i32,
        plan: &LeadLagPlan,
        leader_move_bps: f64,
        disloc_bps: f64,
        now: f64,
    ) -> PyResult<()> {
        let venue = Rc::clone(self.v(follower));
        let Some(guard) = self.lock(follower).try_acquire() else {
            self.ll_skiplog("entry", SkipReason::Busy);
            return Ok(());
        };
        self.record_send(follower);
        self.st.borrow_mut().exec_seq += 1;
        let is_buy = side > 0;
        let info: SendResult = match venue
            .send_taker(is_buy, plan.qty, plan.limit_px, false)
            .await
        {
            Ok(i) => i,
            Err(e) => {
                drop(guard);
                log_error!(
                    ENGINE,
                    "[LL-OPEN] %s send failed: %s",
                    venue.name(),
                    e.to_string()
                );
                return Err(e);
            }
        };
        drop(guard);
        // An UNKNOWN outcome must be registered: the entry gate blocks on `unresolved_ts`, and the
        // reconcile loop must compare the chain instead of the next tick opening a second position.
        if info.unresolved {
            self.mark_unresolved(follower, &info, is_buy);
            self.reconcile_evt.set();
        }
        if info.is_rate_limited_or_stream_down() {
            self.mark_limited(follower, None, "rate limited");
        }
        if info.err.is_some() || info.unresolved || info.filled_base <= 0.0 {
            log_warning!(
                ENGINE,
                "[LL-OPEN] %s %s status=%s err=%s filled=%.6g unresolved=%s",
                venue.name(),
                if is_buy { "BUY" } else { "SELL" },
                info.status.as_str(),
                info.err.clone().unwrap_or_else(|| "-".to_string()),
                info.filled_base,
                info.unresolved
            );
        }
        if info.filled_base <= 0.0 {
            self.ll_skiplog("entry", SkipReason::SendFailed);
            return Ok(());
        }
        // A partial fill with an error/unresolved flag is still a real fill: book it (reconcile will
        // repair the remainder) instead of silently dropping exposure.
        let fill = info.filled_base;
        let px = info.avg_px.unwrap_or(plan.limit_px);
        if !(px > 0.0) {
            return Ok(());
        }
        let fee = venue.fee_bps();
        {
            let mut st = self.st.borrow_mut();
            let s = &mut st.v[follower.idx()];
            s.position += if is_buy { fill } else { -fill };
            s.cash += if is_buy {
                -fill * px * (1.0 + fee / 1e4)
            } else {
                fill * px * (1.0 - fee / 1e4)
            };
            s.volume_usd += fill * px;
            s.last_traded_ts = now;
        }
        self.snap_position(follower);
        let (leader_mid, basis) = {
            let ll = self.ll.borrow();
            let source = PriceSource::parse(&cfg.price_source);
            let mid = ll
                .estimator
                .latest(leader)
                .map(|s| s.px(source))
                .unwrap_or(0.0);
            let basis = ll.estimator.basis_lf(leader).map(|(_, b)| b).unwrap_or(0.0);
            (mid, basis)
        };
        let beta = self.ll.borrow().estimator.stats.beta;
        let expected = plan.cost.expected_move_bps;
        let tau = self.ll.borrow().estimator.stats.tau_lag_sec;
        let pos = ActivePosition {
            id: {
                let mut ll = self.ll.borrow_mut();
                let id = ll.next_id;
                ll.next_id += 1;
                id
            },
            follower,
            leader,
            side,
            qty: fill,
            entry_px: px,
            entry_ts: now,
            entry_fee_bps: fee,
            leader_entry_mid: leader_mid,
            leader_peak_mid: leader_mid,
            basis_at_entry_bps: basis,
            expected_move_bps: expected,
            peak_mark_net_bps: 0.0,
            exit_attempts: 0,
            last_exit_attempt_ts: 0.0,
            tau_at_entry_sec: tau,
            realized_net_usd: 0.0,
            realized_fee_usd: 0.0,
            entry_leader_move_bps: leader_move_bps,
            entry_disloc_bps: disloc_bps,
            entry_beta: beta,
            entry_exp_net_bps: plan.cost.net_bps,
            entry_book_rt_cost_bps: plan.cost.book_rt_cost_bps,
        };
        {
            let mut ll = self.ll.borrow_mut();
            ll.pos = Some(pos.clone());
            ll.force_flatten = false;
            ll.last_decided_ts = now;
        }
        self.ll.borrow().save(&self.paths.ll_state_json);
        log_info!(
            ENGINE,
            "[LL-OPEN] %s %s %.6g @%.6g (leader %s exp move %.2fbps, book rt %.2fbps, beta %.2f, exp net %.2fbps)",
            venue.name(),
            if is_buy { "BUY" } else { "SELL" },
            fill,
            px,
            self.ll_venue_name(leader),
            plan.cost.expected_move_bps,
            plan.cost.book_rt_cost_bps,
            beta,
            plan.cost.net_bps
        );
        // Exit checks run on every book update; make sure a poke covers a quiet book too.
        self.schedule_poke(cfg.exit_retry_sec.max(0.05));
        Ok(())
    }

    async fn ll_execute_exit(
        self: &Rc<Self>,
        cfg: &LeadLagConf,
        reason: ExitReason,
        now: f64,
    ) -> PyResult<()> {
        let Some(pos) = self.ll.borrow().pos.clone() else {
            return Ok(());
        };
        if pos.qty <= 0.0 {
            self.ll_clear_position(cfg, pos, now);
            return Ok(());
        }
        let venue = Rc::clone(self.v(pos.follower));
        let Some(guard) = self.lock(pos.follower).try_acquire() else {
            self.schedule_poke(cfg.exit_retry_sec);
            return Ok(());
        };
        if self.venue_limited(pos.follower) || !self.venue_rate_ok(pos.follower) {
            drop(guard);
            self.schedule_poke(cfg.exit_retry_sec);
            return Ok(());
        }
        let (bid, ask) = {
            let b = venue.book();
            let b = b.borrow();
            (b.best_bid(), b.best_ask())
        };
        let (Some(bid), Some(ask)) = (bid, ask) else {
            drop(guard);
            return Ok(());
        };
        let is_buy = pos.side < 0;
        let base_slip = if reason.is_stop() {
            cfg.stop_slippage_bps
        } else {
            cfg.exit_slippage_bps
        };
        let slip = (base_slip * 1.5_f64.powi(pos.exit_attempts as i32))
            .min(cfg.max_exit_slippage_bps)
            / 1e4;
        let limit = if is_buy {
            venue.px_round(ask * (1.0 + slip), true)
        } else {
            venue.px_round(bid * (1.0 - slip), false)
        };
        self.record_send(pos.follower);
        self.st.borrow_mut().exec_seq += 1;
        let info = match venue.send_taker(is_buy, pos.qty, limit, true).await {
            Ok(i) => i,
            Err(e) => {
                drop(guard);
                log_error!(
                    ENGINE,
                    "[LL-CLOSE] %s send failed: %s",
                    venue.name(),
                    e.to_string()
                );
                self.ll_note_exit_failure(cfg, now);
                return Err(e);
            }
        };
        drop(guard);
        {
            // Only a real send attempt updates this timestamp (not every passive evaluation).
            let mut ll = self.ll.borrow_mut();
            if let Some(p) = ll.pos.as_mut() {
                p.last_exit_attempt_ts = now;
            }
        }
        if info.unresolved {
            // The close may have partially executed: block entries and let the reconcile loop observe
            // the chain instead of repeatedly sending against an unknown position.
            self.mark_unresolved(pos.follower, &info, is_buy);
            self.reconcile_evt.set();
        }
        if info.filled_base <= 0.0 {
            if info.is_rate_limited_or_stream_down() {
                self.mark_limited(pos.follower, None, "rate limited");
            }
            log_warning!(
                ENGINE,
                "[LL-CLOSE] %s %s %.6g status=%s (attempt %d)",
                venue.name(),
                if is_buy { "BUY" } else { "SELL" },
                pos.qty,
                info.status.as_str(),
                pos.exit_attempts + 1
            );
            self.ll_note_exit_failure(cfg, now);
            return Ok(());
        }
        let fill = info.filled_base.min(pos.qty);
        let px = info.avg_px.unwrap_or(limit);
        let fee = venue.fee_bps();
        {
            let mut st = self.st.borrow_mut();
            let s = &mut st.v[pos.follower.idx()];
            s.position += if is_buy { fill } else { -fill };
            s.cash += if is_buy {
                -fill * px * (1.0 + fee / 1e4)
            } else {
                fill * px * (1.0 - fee / 1e4)
            };
            s.volume_usd += fill * px;
            s.last_traded_ts = now;
        }
        self.snap_position(pos.follower);
        let gross = pos.side as f64 * (px - pos.entry_px) * fill;
        // Entry leg at the fee actually paid on entry, exit leg at the current taker fee. (The old
        // `(entry_px + px) * fee` charged the exit rate on both legs.)
        let fee_usd = (pos.entry_px * pos.entry_fee_bps + px * fee) * fill / 1e4;
        let net = gross - fee_usd;
        let remaining = pos.qty - fill;
        let dust = self.v(pos.follower).min_base().max(1e-9);
        let full = remaining < dust;
        let total_net = pos.realized_net_usd + net;
        let total_fee = pos.realized_fee_usd + fee_usd;
        {
            let mut ll = self.ll.borrow_mut();
            // Book the fill exactly once. `record_close` only handles the verdict/cooldowns and takes
            // the cumulative round-trip net, so daily PnL and fees are not double counted.
            ll.add_fill_realized(net, fee_usd);
            if full {
                ll.daily_unrealized_pnl = 0.0;
                ll.record_close(cfg, total_net, now);
                ll.pos = None;
            } else if let Some(p) = ll.pos.as_mut() {
                // Partial close: keep the remainder, accumulate its cost basis, and leave the
                // unrealized mark alone (the position is still open).
                p.qty = remaining;
                p.realized_net_usd = total_net;
                p.realized_fee_usd = total_fee;
                p.exit_attempts += 1;
                p.last_exit_attempt_ts = now;
            }
        }
        let row = TradeRow {
            ts: now,
            pos_id: pos.id,
            leader: pos.leader.key().to_string(),
            follower: pos.follower.key().to_string(),
            side: pos.side,
            exit_reason: reason.as_str().to_string(),
            qty: fill,
            entry_px: pos.entry_px,
            exit_px: px,
            hold_sec: (now - pos.entry_ts).max(0.0),
            leader_move_bps: pos.entry_leader_move_bps,
            disloc_at_entry_bps: pos.entry_disloc_bps,
            est_beta: pos.entry_beta,
            exp_net_bps: pos.entry_exp_net_bps,
            book_rt_cost_bps: pos.entry_book_rt_cost_bps,
            entry_fee_bps: pos.entry_fee_bps,
            exit_fee_bps: fee,
            gross_pnl_usd: gross,
            fee_usd,
            net_pnl_usd: net,
            net_pnl_bps: if pos.entry_px > 0.0 {
                net / (pos.entry_px * fill) * 1e4
            } else {
                0.0
            },
            daily_pnl_usd: self.ll.borrow().daily_realized_pnl,
            book_update_ts: self.ll.borrow().last_book_ts,
            decided_ts: now,
        };
        state::append_trade(&self.paths.ll_trades_csv, &row);
        self.ll.borrow().save(&self.paths.ll_state_json);
        log_info!(
            ENGINE,
            "[LL-CLOSE] %s %s %.6g @%.6g reason=%s net $%.4f (%.2fbps) remaining %.6g",
            venue.name(),
            if is_buy { "BUY" } else { "SELL" },
            fill,
            px,
            reason.as_str(),
            net,
            row.net_pnl_bps,
            remaining.max(0.0)
        );
        if self.ll.borrow().pos.is_some() {
            self.schedule_poke(cfg.exit_retry_sec);
        } else {
            self.schedule_poke(cfg.post_trade_cooldown_sec.max(0.05));
        }
        Ok(())
    }

    fn ll_note_exit_failure(self: &Rc<Self>, cfg: &LeadLagConf, now: f64) {
        let mut retry = false;
        {
            let mut ll = self.ll.borrow_mut();
            if let Some(p) = ll.pos.as_mut() {
                p.exit_attempts += 1;
                p.last_exit_attempt_ts = now;
                retry = p.exit_attempts as i64 >= cfg.max_exit_retries;
            }
        }
        if retry {
            log_critical!(
                ENGINE,
                "[LL] exit retries exhausted — keeping reduce-only attempts until flat"
            );
        }
        self.ll.borrow().save(&self.paths.ll_state_json);
        self.schedule_poke(cfg.exit_retry_sec.max(0.02));
    }

    fn ll_clear_position(&self, cfg: &LeadLagConf, pos: ActivePosition, now: f64) {
        {
            let mut ll = self.ll.borrow_mut();
            ll.pos = None;
            ll.force_flatten = false;
            ll.daily_unrealized_pnl = 0.0;
            // All fills of this position were already booked; only the round-trip verdict remains.
            ll.record_close(cfg, pos.realized_net_usd, now);
        }
        self.ll.borrow().save(&self.paths.ll_state_json);
    }

    /// Reconciliation hook (LIVE): adopt an orphan follower position for a protective flatten, and enforce
    /// the leader zero-position invariant.
    pub fn ll_on_reconcile(&self, venue: VenueId, chain: f64) {
        let cfg = self.ll_conf();
        if !cfg.enabled || self.mode.is_shadow() {
            return;
        }
        let now = clock::now();
        let tol = self.cfg.borrow().net_tolerance_base;
        let (pos_leader, has_pos, pos_follower, pos_side, pos_qty) = {
            let ll = self.ll.borrow();
            (
                ll.pos.as_ref().map(|p| p.leader),
                ll.pos.is_some(),
                ll.pos.as_ref().map(|p| p.follower),
                ll.pos.as_ref().map(|p| p.side).unwrap_or(0),
                ll.pos.as_ref().map(|p| p.qty).unwrap_or(0.0),
            )
        };
        // Hold a local position's roles exactly. Without one, fall back to the configured fixed mode;
        // the old `estimator.stats.leader` was None during startup (before market data) and in Auto
        // while the leader flipped, so orphan chain positions and stale `ll-state` positions went
        // undetected. In Auto with no decided leader we cannot attribute the chain: halt loudly.
        let leader = match pos_leader {
            Some(l) => l,
            None => match LeaderMode::parse(&cfg.leader_mode) {
                LeaderMode::Entropy => VenueId::Entropy,
                LeaderMode::Hedge => VenueId::Hedge,
                LeaderMode::Auto => {
                    if chain.abs() > tol {
                        log_critical!(
                            ENGINE,
                            "[LL] chain position %.6g on %s cannot be attributed (Auto leader undetermined) — trading halted",
                            chain,
                            self.ll_venue_name(venue)
                        );
                        self.ll.borrow_mut().halted = true;
                    }
                    return;
                }
            },
        };
        let follower = leader.other();
        if venue == leader && chain.abs() > tol {
            log_critical!(
                ENGINE,
                "[LL] leader %s has a non-zero chain position %.6g — new entries blocked (manual review)",
                self.ll_venue_name(leader),
                chain
            );
            self.ll.borrow_mut().halted = true;
            return;
        }
        if venue != follower {
            return;
        }
        if has_pos {
            if chain.abs() <= tol {
                let mut ll = self.ll.borrow_mut();
                ll.pos = None;
                ll.daily_unrealized_pnl = 0.0;
                drop(ll);
                self.ll.borrow().save(&self.paths.ll_state_json);
                log_warning!(
                    ENGINE,
                    "[LL] chain is flat but a local position was open — cleared"
                );
            } else if pos_follower == Some(follower) {
                let want = pos_side as f64 * pos_qty;
                if (chain - want).abs() > tol {
                    log_warning!(
                        ENGINE,
                        "[LL] chain position %.6g differs from local %.6g — adopting the chain and flattening",
                        chain,
                        want
                    );
                    let mut ll = self.ll.borrow_mut();
                    if let Some(p) = ll.pos.as_mut() {
                        p.qty = chain.abs();
                        p.side = if chain > 0.0 { 1 } else { -1 };
                    }
                    ll.force_flatten = true;
                    drop(ll);
                    self.ll.borrow().save(&self.paths.ll_state_json);
                }
            }
            return;
        }
        if chain.abs() * 1.0 <= tol {
            return;
        }
        // Orphan chain position with no local record: take it over and flatten it.
        let book_px = self.v(follower).book().borrow().mid().unwrap_or(0.0);
        let (leader_mid, basis) = {
            let ll = self.ll.borrow();
            let source = PriceSource::parse(&cfg.price_source);
            (
                ll.estimator
                    .latest(leader)
                    .map(|s| s.px(source))
                    .unwrap_or(0.0),
                ll.estimator.basis_lf(leader).map(|(_, b)| b).unwrap_or(0.0),
            )
        };
        let id = {
            let mut ll = self.ll.borrow_mut();
            let id = ll.next_id;
            ll.next_id += 1;
            ll.pos = Some(ActivePosition {
                id,
                follower,
                leader,
                side: if chain > 0.0 { 1 } else { -1 },
                qty: chain.abs(),
                entry_px: book_px,
                entry_ts: now,
                entry_fee_bps: self.v(follower).fee_bps(),
                leader_entry_mid: leader_mid,
                leader_peak_mid: leader_mid,
                basis_at_entry_bps: basis,
                expected_move_bps: 0.0,
                peak_mark_net_bps: 0.0,
                exit_attempts: 0,
                last_exit_attempt_ts: 0.0,
                tau_at_entry_sec: 0.0,
                realized_net_usd: 0.0,
                realized_fee_usd: 0.0,
                entry_leader_move_bps: 0.0,
                entry_disloc_bps: 0.0,
                entry_beta: 0.0,
                entry_exp_net_bps: 0.0,
                entry_book_rt_cost_bps: 0.0,
            });
            ll.force_flatten = true;
            id
        };
        self.ll.borrow().save(&self.paths.ll_state_json);
        log_critical!(
            ENGINE,
            "[LL] adopted orphan %s position %.6g as #%d — forcing a protective reduce-only flatten",
            self.ll_venue_name(follower),
            chain,
            id
        );
    }

    /// Graceful shutdown: flatten the follower position with reduce-only IOC (10 s budget).
    pub async fn ll_shutdown_flatten(self: &Rc<Self>) {
        let cfg = self.ll_conf();
        if !cfg.enabled || !cfg.flatten_on_shutdown {
            return;
        }
        if self.ll.borrow().pos.is_none() {
            return;
        }
        let deadline = clock::now() + 10.0;
        while self.ll.borrow().pos.is_some() && clock::now() < deadline {
            let now = clock::now();
            if let Err(e) = self
                .ll_execute_exit(&cfg, ExitReason::EmergencyCircuit, now)
                .await
            {
                log_warning!(
                    ENGINE,
                    "[LL] shutdown flatten attempt failed: %s",
                    e.to_string()
                );
            }
            if self.ll.borrow().pos.is_none() {
                break;
            }
            crate::sync::sleep(cfg.exit_retry_sec.max(0.05)).await;
        }
        if self.ll.borrow().pos.is_some() {
            log_critical!(
                ENGINE,
                "[LL] shutdown flatten timed out — a reduce-only position remains"
            );
        }
    }

    /// Status-line suffix (only appended while lead-lag is enabled).
    pub fn ll_status_suffix(&self) -> String {
        let cfg = self.ll_conf();
        let ll = self.ll.borrow();
        let s = ll.estimator.stats;
        let leader = s
            .leader
            .map(|v| {
                if v == VenueId::Entropy {
                    "ENTROPY"
                } else {
                    "HEDGE"
                }
            })
            .unwrap_or("-");
        let exec_leader = s.leader.or_else(|| {
            if s.llr_eh > s.llr_he {
                Some(VenueId::Entropy)
            } else if s.llr_he > s.llr_eh {
                Some(VenueId::Hedge)
            } else {
                None
            }
        });
        let exec_ms = match exec_leader {
            Some(l) => format!("{:.0}ms", ll.estimator.exec_latency_sec(l, &cfg) * 1000.0),
            None => "-".to_string(),
        };
        let pos = match &ll.pos {
            Some(p) => format!(
                "{} {} {:.6}@{:.6}",
                if p.side > 0 { "LONG" } else { "SHORT" },
                if p.follower == VenueId::Entropy {
                    "ENTROPY"
                } else {
                    "HEDGE"
                },
                p.qty,
                p.entry_px
            ),
            None => "flat".to_string(),
        };
        let age_e = if s.feed_age_entropy_samples > 0 {
            format!("{:.0}/{:.0}ms", s.feed_age_entropy_p50_ms, s.feed_age_entropy_p90_ms)
        } else {
            "-".to_string()
        };
        let age_h = if s.feed_age_hedge_samples > 0 {
            format!("{:.0}/{:.0}ms", s.feed_age_hedge_p50_ms, s.feed_age_hedge_p90_ms)
        } else {
            "-".to_string()
        };
        format!(
            " | LL leader {} llr {:.2}/{:.2} beta {:.2} hit {:.2} exec {} age E {} H {} pos {} trades {} daily ${:.2}{}",
            leader,
            s.llr_eh,
            s.llr_he,
            s.beta,
            s.hit_rate,
            exec_ms,
            age_e,
            age_h,
            pos,
            ll.trades,
            ll.daily_realized_pnl,
            if ll.halted { " HALTED" } else { "" }
        )
    }
}

fn read_seed_premium(path: &std::path::Path) -> Option<f64> {
    let text = std::fs::read_to_string(path).ok()?;
    let mut lines = text.lines();
    let header: Vec<&str> = lines.next()?.split(',').collect();
    let idx = header.iter().position(|h| *h == "premium_mean_bps")?;
    let mut last: Option<f64> = None;
    for line in lines {
        let cols: Vec<&str> = line.split(',').collect();
        if let Some(x) = cols.get(idx).and_then(|s| s.trim().parse::<f64>().ok()) {
            if x.is_finite() {
                last = Some(x);
            }
        }
    }
    last
}
