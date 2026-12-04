//! Pure entry gate and the P1..P5 exit priority state machine.

use crate::config::LeadLagConf;

use super::state::ActivePosition;
use super::{ExitReason, MarkState, SkipReason};

/// Snapshot of the quantities the entry gate needs (all in bps unless noted).
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct EntryCtx {
    /// `d * (P_lead(t) / P_lead(t-W) - 1) * 1e4` for the candidate side
    pub leader_delta_bps: f64,
    /// rolling leader volatility over the impulse window
    pub vol_lead_bps: f64,
    /// leader retrace from the window extreme, in bps of the reference price
    pub leader_retrace_bps: f64,
    /// follower's same-direction move over the impulse window
    pub follower_delta_bps: f64,
    pub disloc_bps: f64,
    pub leader_spread_bps: f64,
    pub follower_spread_bps: f64,
    pub leader_fresh: bool,
    pub follower_fresh: bool,
    /// empirical estimator agrees with this direction (and is warm)
    pub empirical_ok: bool,
    /// estimated exchange-time catch-up lag `tau_hat` (seconds; 0 = unmeasured)
    pub catchup_lag_sec: f64,
    /// exchange-time execution latency = leader_feed_age_p50 + signal_persist_sec + order_latency(follower) (seconds; 0 = off)
    pub exec_latency_sec: f64,
    /// expected remaining follower move after `exec_latency_sec` (bps)
    pub expected_remaining_move_bps: f64,
    /// minimum required move to clear round-trip costs + `min_net_edge_bps` (bps; 0 = off)
    pub min_required_move_bps: f64,
}

/// Outcome of one entry evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryOutcome {
    /// all conditions met for at least `signal_persist_sec`
    Go,
    /// conditions met, persistence clock running
    Arm,
    Skip(SkipReason),
}

/// Entry gate (docs/lead-lag-plan.md §3.1). `armed_since` is the engine's per-side arm timestamp.
#[allow(clippy::neg_cmp_op_on_partial_ord)] // NaN impulses are rejected
pub fn evaluate_entry(
    cfg: &LeadLagConf,
    ctx: &EntryCtx,
    now: f64,
    armed_since: Option<f64>,
) -> EntryOutcome {
    if !ctx.leader_fresh {
        return EntryOutcome::Skip(SkipReason::StaleLeader);
    }
    if !ctx.follower_fresh {
        return EntryOutcome::Skip(SkipReason::StaleFollower);
    }
    if ctx.leader_spread_bps > cfg.max_leader_spread_bps {
        return EntryOutcome::Skip(SkipReason::LeaderSpread);
    }
    if ctx.follower_spread_bps > cfg.max_follower_spread_bps {
        return EntryOutcome::Skip(SkipReason::FollowerSpread);
    }
    if !ctx.empirical_ok {
        return EntryOutcome::Skip(SkipReason::EmpiricalEdge);
    }
    if !(ctx.leader_delta_bps > 0.0) || ctx.leader_delta_bps < cfg.min_impulse_bps {
        return EntryOutcome::Skip(SkipReason::NoImpulse);
    }
    if cfg.min_impulse_zscore > 0.0 {
        let sigma = ctx.vol_lead_bps.max(cfg.vol_floor_bps);
        let z = ctx.leader_delta_bps / sigma;
        if z < cfg.min_impulse_zscore {
            return EntryOutcome::Skip(SkipReason::LowZScore);
        }
    }
    if ctx.vol_lead_bps > cfg.max_volatility_bps {
        return EntryOutcome::Skip(SkipReason::Volatility);
    }
    if ctx.disloc_bps < cfg.min_disloc_bps {
        return EntryOutcome::Skip(SkipReason::LowDislocation);
    }
    if ctx.follower_delta_bps > cfg.max_follower_caught_frac * ctx.leader_delta_bps {
        return EntryOutcome::Skip(SkipReason::FollowerCaughtUp);
    }
    if ctx.leader_retrace_bps > cfg.max_leader_retrace_frac * ctx.leader_delta_bps {
        return EntryOutcome::Skip(SkipReason::LeaderRetrace);
    }
    if ctx.exec_latency_sec > 0.0 {
        if !(ctx.catchup_lag_sec > 0.0) {
            if cfg.require_empirical_edge {
                return EntryOutcome::Skip(SkipReason::LatencyUnknown);
            }
        } else {
            if ctx.catchup_lag_sec <= ctx.exec_latency_sec {
                return EntryOutcome::Skip(SkipReason::LatencyTooHigh);
            }
            if ctx.min_required_move_bps > 0.0
                && ctx.expected_remaining_move_bps < ctx.min_required_move_bps
            {
                return EntryOutcome::Skip(SkipReason::EdgeGoneAfterLatency);
            }
        }
    }
    if cfg.signal_persist_sec <= 0.0 {
        // No persistence requirement: fire on the first qualifying evaluation.
        return EntryOutcome::Go;
    }
    match armed_since {
        None => EntryOutcome::Arm,
        Some(a) if now - a < cfg.signal_persist_sec => EntryOutcome::Arm,
        Some(_) => EntryOutcome::Go,
    }
}

/// Dynamic take-profit target: `clamp(tp_capture_frac * expected_move, min_tp, take_profit)`.
pub fn target_tp_bps(cfg: &LeadLagConf, expected_move_bps: f64) -> f64 {
    (cfg.tp_capture_frac * expected_move_bps)
        .max(cfg.min_tp_bps)
        .min(cfg.take_profit_bps)
}

/// Effective time stop (adaptive mode uses the measured catching-up lag).
pub fn effective_max_hold_sec(cfg: &LeadLagConf, tau_lag_sec: f64) -> f64 {
    if cfg.adaptive_timeout_mult > 0.0 && tau_lag_sec > 0.0 {
        (cfg.adaptive_timeout_mult * tau_lag_sec).clamp(cfg.min_hold_sec * 4.0, cfg.max_hold_sec)
    } else {
        cfg.max_hold_sec
    }
}

/// Strict priority: P1 emergency/stale > P2 early reversal/vanish > P3 hard stop > P4 take profit >
/// P5 timeout. Returns the FIRST matching reason.
pub fn evaluate_exit(
    cfg: &LeadLagConf,
    _pos: &ActivePosition,
    m: &MarkState,
) -> Option<ExitReason> {
    // P1
    if m.emergency || m.risk_hard {
        return Some(ExitReason::EmergencyCircuit);
    }
    if m.leader_stale {
        return Some(ExitReason::LeaderStale);
    }
    // P2 — early loss cut while the follower has not reacted yet
    if m.leader_pnl_bps <= -cfg.leader_reversal_stop_bps {
        return Some(ExitReason::LeaderReversal);
    }
    if m.leader_retrace_bps >= cfg.leader_retrace_stop_bps && m.mark_net_bps < cfg.min_tp_bps {
        return Some(ExitReason::LeaderReversal);
    }
    if m.hold_sec >= cfg.min_hold_sec
        && m.disloc_bps <= cfg.disloc_vanish_bps
        && m.mark_net_bps < cfg.min_tp_bps
    {
        return Some(ExitReason::DislocVanish);
    }
    // P3
    if m.mark_net_bps <= -cfg.adverse_stop_bps {
        return Some(ExitReason::AdverseStop);
    }
    // P4
    if m.mark_net_bps >= target_tp_bps(cfg, m.expected_move_bps) {
        return Some(ExitReason::TakeProfit);
    }
    if m.disloc_bps <= cfg.converge_exit_bps && m.mark_net_bps >= cfg.min_tp_bps {
        return Some(ExitReason::TakeProfit);
    }
    if cfg.trailing_activate_bps > 0.0
        && _pos.peak_mark_net_bps >= cfg.trailing_activate_bps
        && _pos.peak_mark_net_bps - m.mark_net_bps >= cfg.trailing_drawdown_bps
    {
        return Some(ExitReason::TrailingTP);
    }
    // P5
    if m.hold_sec >= effective_max_hold_sec(cfg, _pos.tau_at_entry_sec) {
        return Some(ExitReason::TimeoutExit);
    }
    None
}
