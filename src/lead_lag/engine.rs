//! Runtime bridge: `impl Engine` methods that drive the lead-lag strategy.
//!
//! Concurrency contract: every method follows the engine rules (single thread, `RefCell` borrows never
//! live across an `.await`; the venue lock of the follower is taken through [`crate::sync::AsyncLock`]).

use std::rc::Rc;

use crate::clock;
use crate::config::LeadLagConf;
use crate::engine::{Engine, PyResult};
use crate::logfmt::names::ENGINE;
use crate::venue::{SendResult, VenueId};
use crate::{log_critical, log_error, log_info, log_warning};

use super::cost::{self, CostParams};
use super::signal::{self, EntryCtx, EntryOutcome};
use super::state::{self, ActivePosition, LeadLagState, TradeRow};
use super::{BookSample, ExitReason, LeadLagPlan, MarkState, PriceSource, SkipReason};

impl Engine {
    /// Copy of the lead-lag config (cheap enough per book frame; keeps borrows short).
    pub fn ll_conf(&self) -> LeadLagConf {
        self.cfg.borrow().lead_lag.clone()
    }

    /// Feed callback hook: record one BBO sample. Synchronous (called from the feeds' notify).
    pub fn ll_on_book_update(&self, venue: VenueId, now: f64) {
        let cfg = self.cfg.borrow();
        if !cfg.lead_lag.enabled {
            return;
        }
        let sample = {
            let b = self.v(venue).book();
            let b = b.borrow();
            BookSample::from_book(&b, now)
        };
        let Some(sample) = sample else { return };
        let mut ll = self.ll.borrow_mut();
        ll.estimator.on_book(venue, sample, &cfg.lead_lag);
        ll.last_book_ts = now;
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
            self.ll_skiplog("entry", SkipReason::Halted);
            return Ok(());
        }
        if cooldown || blocked {
            self.ll_skiplog("entry", SkipReason::Cooldown);
            if cfg.signal_persist_sec > 0.0 {
                self.schedule_poke(cfg.signal_persist_sec);
            }
            return Ok(());
        }
        // Engine-wide safety gates shared with the legacy engine.
        {
            let st = self.st.borrow();
            if st.venue_down.iter().any(|d| d.is_some()) {
                self.ll_skiplog("entry", SkipReason::VenueDown);
                return Ok(());
            }
            if st.unresolved_ts.iter().any(|t| t.is_some())
                || st.reconcile_pending.iter().any(|p| p.is_some())
            {
                self.ll_skiplog("entry", SkipReason::UnknownOutcome);
                return Ok(());
            }
        }
        let (leader, snap) = {
            let mut ll = self.ll.borrow_mut();
            ll.estimator.refresh(&cfg, now);
            let prev = ll.estimator.stats.leader;
            let chosen = ll.estimator.choose_leader(&cfg, prev);
            (chosen, ll.estimator.stats)
        };
        let Some(leader) = leader else {
            self.ll_skiplog("entry", SkipReason::NoLeader);
            return Ok(());
        };
        let follower = self.ll_leader_follower(leader);
        let source = PriceSource::parse(&cfg.price_source);
        let now_imp = now - cfg.impulse_window_sec;

        let (leader_px, leader_prev) = {
            let ll = self.ll.borrow();
            (
                ll.estimator.latest(leader).map(|s| s.px(source)),
                ll.estimator.price_at(leader, now_imp, source),
            )
        };
        let (Some(leader_px), Some(leader_prev)) = (leader_px, leader_prev) else {
            self.ll_skiplog("entry", SkipReason::NoImpulse);
            return Ok(());
        };
        if !(leader_prev > 0.0) {
            return Ok(());
        }
        let raw_delta = (leader_px / leader_prev - 1.0) * 1e4;
        if raw_delta == 0.0 {
            self.ll_skiplog("entry", SkipReason::NoImpulse);
            return Ok(());
        }
        let side = if raw_delta > 0.0 { 1 } else { -1 };
        let leader_delta = raw_delta * side as f64;

        // Follower move over the same window and the leader retrace from its extreme.
        let (follower_now, follower_prev, extreme) = {
            let ll = self.ll.borrow();
            (
                ll.estimator.latest(follower).map(|s| s.px(source)),
                ll.estimator.price_at(follower, now_imp, source),
                ll.estimator
                    .extreme_in(leader, now_imp, now, source, side == 1),
            )
        };
        let (Some(follower_now), Some(follower_prev)) = (follower_now, follower_prev) else {
            self.ll_skiplog("entry", SkipReason::NoImpulse);
            return Ok(());
        };
        if !(follower_prev > 0.0) {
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
            self.ll_skiplog("entry", SkipReason::LowDislocation);
            return Ok(());
        };
        let vol_lead = {
            let ll = self.ll.borrow();
            ll.estimator
                .vol_bps(leader, source, cfg.impulse_window_sec, cfg.grid_ms)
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
            (
                lb.is_fresh(staleness) && lb.data_fresh(lg, dlag),
                lb.mid()
                    .map(|m| (lb.best_ask().unwrap_or(m) - lb.best_bid().unwrap_or(m)) / m * 1e4)
                    .unwrap_or(1e9),
                fb.is_fresh(staleness) && fb.data_fresh(fg, dlag),
                fb.mid()
                    .map(|m| (fb.best_ask().unwrap_or(m) - fb.best_bid().unwrap_or(m)) / m * 1e4)
                    .unwrap_or(1e9),
            )
        };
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
                self.schedule_poke(cfg.signal_persist_sec.max(0.02));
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
            beta: snap.beta,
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
        if let Some(block) =
            self.risk_gate_leg(follower, side as f64 * plan.qty, plan.limit_px, now)
        {
            log_info!(
                ENGINE,
                "[LL] risk gate blocked entry on %s: %s",
                self.ll_venue_name(follower),
                block
            );
            self.ll_skiplog("entry", SkipReason::RiskGate);
            return Ok(());
        }
        self.ll_execute_entry(&cfg, leader, follower, side, &plan, now)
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
                p.last_exit_attempt_ts = now;
            }
            // Track the unrealized PnL for the daily kill switch (realized + unrealized).
            let unreal = pos.qty * pos.entry_px * mark_net / 1e4;
            ll.daily_unrealized_pnl = unreal;
            if ll.daily_realized_pnl + unreal <= -cfg.daily_loss_stop_usd {
                ll.halted = true;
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
        } else if pos.exit_attempts > 0 {
            self.schedule_poke(cfg.exit_retry_sec.max(0.02));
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
        if info.err.is_some() || info.unresolved || info.filled_base <= 0.0 {
            if info.is_rate_limited_or_stream_down() {
                self.mark_limited(follower, None, "rate limited");
            }
            log_warning!(
                ENGINE,
                "[LL-OPEN] %s %s rejected: status=%s err=%s",
                venue.name(),
                if is_buy { "BUY" } else { "SELL" },
                info.status.as_str(),
                info.err.clone().unwrap_or_else(|| "-".to_string())
            );
            self.ll_skiplog("entry", SkipReason::SendFailed);
            return Ok(());
        }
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
            self.ll_clear_position(cfg, reason, pos, now, 0.0, 0.0, 0.0);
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
        let fee_usd = (pos.entry_px + px) * fill * fee / 1e4;
        let net = gross - fee_usd;
        let remaining = pos.qty - fill;
        let mut ll = self.ll.borrow_mut();
        ll.daily_realized_pnl += net;
        ll.fees_usd += fee_usd;
        ll.daily_unrealized_pnl = 0.0;
        if remaining <= self.st.borrow().min_base.max(1e-9) {
            ll.record_close(cfg, net, fee_usd, now);
        }
        drop(ll);
        let mut row = TradeRow {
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
            leader_move_bps: 0.0,
            disloc_at_entry_bps: pos.basis_at_entry_bps,
            est_beta: self.ll.borrow().estimator.stats.beta,
            exp_net_bps: 0.0,
            book_rt_cost_bps: 0.0,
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
        row.exp_net_bps = row.net_pnl_bps;
        state::append_trade(&self.paths.ll_trades_csv, &row);
        {
            let mut ll = self.ll.borrow_mut();
            if remaining <= self.st.borrow().min_base.max(1e-9) {
                ll.pos = None;
            } else if let Some(p) = ll.pos.as_mut() {
                p.qty = remaining;
                p.exit_attempts += 1;
                p.last_exit_attempt_ts = now;
            }
        }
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
        if remaining > 0.0 {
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

    fn ll_clear_position(
        &self,
        cfg: &LeadLagConf,
        reason: ExitReason,
        pos: ActivePosition,
        now: f64,
        gross: f64,
        fee: f64,
        px: f64,
    ) {
        let net = gross - fee;
        {
            let mut ll = self.ll.borrow_mut();
            ll.pos = None;
            ll.force_flatten = false;
            ll.daily_unrealized_pnl = 0.0;
            ll.record_close(cfg, net, fee, now);
        }
        let _ = reason;
        let _ = px;
        let _ = pos;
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
        let (leader, has_pos, pos_follower, pos_side, pos_qty) = {
            let ll = self.ll.borrow();
            (
                ll.estimator.stats.leader,
                ll.pos.is_some(),
                ll.pos.as_ref().map(|p| p.follower),
                ll.pos.as_ref().map(|p| p.side).unwrap_or(0),
                ll.pos.as_ref().map(|p| p.qty).unwrap_or(0.0),
            )
        };
        let Some(leader) = leader else { return };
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
        format!(
            " | LL leader {} llr {:.2}/{:.2} beta {:.2} hit {:.2} pos {} trades {} daily ${:.2}{}",
            leader,
            s.llr_eh,
            s.llr_he,
            s.beta,
            s.hit_rate,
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
