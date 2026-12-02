//! Lead-lag directional arbitrage across the two venues (Entropy/HL builder dex <-> Lighter).
//!
//! This module is self-contained and OFF unless `lead_lag.enabled: true`. It never touches the legacy
//! two-leg hedge engine: `evaluate()` dispatches to [`engine::ll_evaluate`], `maybe_hedge()` is a no-op and
//! the lead venue is never sent an order (a directional position is opened on the follower only).
//!
//! Design: `docs/lead-lag-plan.md`. Module map:
//! * [`estimator`] — high-frequency book ring buffers, structural basis, grid CCF/LLR, impulse tracker;
//! * [`cost`] — real L2 depth walk on both sides + taker/maker fee ledger, economic limit, sizing;
//! * [`signal`] — pure entry gate + five-level exit priority state machine;
//! * [`state`] — `ActivePosition`, `ll-state-<SYM>.json`, metrics, CSV;
//! * [`engine`] — the `impl Engine` runtime bridge (`ll_on_book_update`, `ll_evaluate`, ...).

pub mod cost;
pub mod engine;
pub mod estimator;
pub mod signal;
pub mod state;

pub use state::LeadLagState;

use crate::book::OrderBook;

/// `lead_lag.leader_mode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaderMode {
    Entropy,
    Hedge,
    Auto,
}

impl LeaderMode {
    pub fn parse(s: &str) -> LeaderMode {
        match s {
            "entropy" => LeaderMode::Entropy,
            "hedge" => LeaderMode::Hedge,
            _ => LeaderMode::Auto,
        }
    }
}

/// `lead_lag.price_source`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PriceSource {
    Mid,
    Micro,
}

impl PriceSource {
    pub fn parse(s: &str) -> PriceSource {
        match s {
            "micro" => PriceSource::Micro,
            _ => PriceSource::Mid,
        }
    }
}

/// Execution style of one side of a round trip (v1: taker only, maker reserved for passive exits).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderStyle {
    Taker,
    Maker,
}

impl OrderStyle {
    pub fn fee_bps(self, taker: f64, maker: f64) -> f64 {
        match self {
            OrderStyle::Taker => taker,
            OrderStyle::Maker => maker,
        }
    }
}

/// Priority exit reasons, P1 (highest) .. P5 (lowest).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitReason {
    EmergencyCircuit,
    LeaderStale,
    LeaderReversal,
    DislocVanish,
    AdverseStop,
    TakeProfit,
    TrailingTP,
    TimeoutExit,
}

impl ExitReason {
    pub fn as_str(self) -> &'static str {
        match self {
            ExitReason::EmergencyCircuit => "emergency_circuit",
            ExitReason::LeaderStale => "leader_stale",
            ExitReason::LeaderReversal => "leader_reversal",
            ExitReason::DislocVanish => "disloc_vanish",
            ExitReason::AdverseStop => "adverse_stop",
            ExitReason::TakeProfit => "take_profit",
            ExitReason::TrailingTP => "trailing_tp",
            ExitReason::TimeoutExit => "timeout_exit",
        }
    }
    pub fn is_stop(self) -> bool {
        matches!(
            self,
            ExitReason::EmergencyCircuit
                | ExitReason::LeaderStale
                | ExitReason::LeaderReversal
                | ExitReason::DislocVanish
                | ExitReason::AdverseStop
                | ExitReason::TimeoutExit
        )
    }
}

/// Why an entry was not taken (also the telemetry/CSV `skip_reason`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkipReason {
    Disabled,
    Halted,
    Cooldown,
    Window,
    NoLeader,
    EmpiricalEdge,
    StaleLeader,
    StaleFollower,
    LeaderSpread,
    FollowerSpread,
    NoImpulse,
    LowZScore,
    Volatility,
    LowDislocation,
    FollowerCaughtUp,
    LeaderRetrace,
    Persisting,
    Busy,
    RateLimited,
    VenueDown,
    UnknownOutcome,
    PositionOpen,
    RiskGate,
    InsufficientNetEdge,
    BelowMinNotional,
    NoDepth,
    SendFailed,
}

impl SkipReason {
    pub fn as_str(self) -> &'static str {
        match self {
            SkipReason::Disabled => "disabled",
            SkipReason::Halted => "halted",
            SkipReason::Cooldown => "cooldown",
            SkipReason::Window => "window",
            SkipReason::NoLeader => "no_leader",
            SkipReason::EmpiricalEdge => "empirical_edge",
            SkipReason::StaleLeader => "stale_leader",
            SkipReason::StaleFollower => "stale_follower",
            SkipReason::LeaderSpread => "leader_spread",
            SkipReason::FollowerSpread => "follower_spread",
            SkipReason::NoImpulse => "no_impulse",
            SkipReason::LowZScore => "low_zscore",
            SkipReason::Volatility => "volatility",
            SkipReason::LowDislocation => "low_dislocation",
            SkipReason::FollowerCaughtUp => "follower_caught_up",
            SkipReason::LeaderRetrace => "leader_retrace",
            SkipReason::Persisting => "persisting",
            SkipReason::Busy => "busy",
            SkipReason::RateLimited => "rate_limited",
            SkipReason::VenueDown => "venue_down",
            SkipReason::UnknownOutcome => "unknown_outcome",
            SkipReason::PositionOpen => "position_open",
            SkipReason::RiskGate => "risk_gate",
            SkipReason::InsufficientNetEdge => "insufficient_net_edge",
            SkipReason::BelowMinNotional => "below_min_notional",
            SkipReason::NoDepth => "no_depth",
            SkipReason::SendFailed => "send_failed",
        }
    }
}

/// One BBO observation of one venue.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BookSample {
    pub ts: f64,
    pub bid: f64,
    pub bid_sz: f64,
    pub ask: f64,
    pub ask_sz: f64,
}

impl BookSample {
    /// `None` unless the book has a valid two-sided touch (`best_bid < best_ask`).
    pub fn from_book(b: &OrderBook, ts: f64) -> Option<BookSample> {
        let (bid, bid_sz, ask, ask_sz) = b.top4();
        let (bid, bid_sz, ask, ask_sz) = (bid?, bid_sz?, ask?, ask_sz?);
        if !(bid.is_finite() && ask.is_finite() && bid > 0.0 && ask > bid) {
            return None;
        }
        Some(BookSample {
            ts,
            bid,
            bid_sz,
            ask,
            ask_sz,
        })
    }

    pub fn mid(&self) -> f64 {
        (self.bid + self.ask) / 2.0
    }

    /// L1 size-weighted microprice; falls back to mid when the top is empty.
    pub fn micro(&self) -> f64 {
        let q = self.bid_sz + self.ask_sz;
        if q > 0.0 {
            (self.bid * self.ask_sz + self.ask * self.bid_sz) / q
        } else {
            self.mid()
        }
    }

    pub fn px(&self, source: PriceSource) -> f64 {
        match source {
            PriceSource::Mid => self.mid(),
            PriceSource::Micro => self.micro(),
        }
    }

    pub fn spread_bps(&self) -> f64 {
        let m = self.mid();
        if m > 0.0 {
            (self.ask - self.bid) / m * 1e4
        } else {
            0.0
        }
    }
}

/// Full fee/slippage breakdown of a planned round trip.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct CostBreakdown {
    /// VWAP of walking the follower entry side for the chosen size.
    pub entry_vwap: f64,
    /// VWAP of walking the follower exit side at the CURRENT book (no projected move).
    pub exit_vwap_now: f64,
    /// Round-trip spread + L2 impact, in bps of the entry notional.
    pub book_rt_cost_bps: f64,
    pub entry_fee_bps: f64,
    pub exit_fee_bps: f64,
    pub expected_move_bps: f64,
    pub net_usd: f64,
    pub net_bps: f64,
}

/// A sized follower order with the IOC price clamp.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LeadLagPlan {
    /// +1 long follower, -1 short follower
    pub side: i32,
    pub qty: f64,
    /// IOC limit: Long never pays above this; Short never sells below it.
    pub limit_px: f64,
    pub cost: CostBreakdown,
}

/// Current market/position marks used by [`signal::evaluate_exit`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MarkState {
    pub now: f64,
    pub hold_sec: f64,
    /// executable net PnL of closing now (bps of entry notional)
    pub mark_net_bps: f64,
    /// current residual dislocation for the position's side (bps, > 0 = still dislocated)
    pub disloc_bps: f64,
    /// `d * (P_leader(t)/P_leader(entry) - 1) * 1e4`
    pub leader_pnl_bps: f64,
    /// leader has retraced this many bps from the most favourable price since entry
    pub leader_retrace_bps: f64,
    pub leader_stale: bool,
    pub emergency: bool,
    pub risk_hard: bool,
    /// expected follower move at entry (bps)
    pub expected_move_bps: f64,
}
