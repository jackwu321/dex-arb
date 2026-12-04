//! Persistent lead-lag state (`ll-state-<SYM>.json`) and the trade CSV (`ll-trades[-rs]-<SYM>.csv`).

use std::io::Write;
use std::path::Path;

use serde_json::{json, Map, Value};

use crate::venue::VenueId;

use super::estimator::LeadLagEstimator;

/// One active directional position on the follower venue.
#[derive(Debug, Clone, PartialEq)]
pub struct ActivePosition {
    pub id: u64,
    pub follower: VenueId,
    pub leader: VenueId,
    pub side: i32,
    pub qty: f64,
    pub entry_px: f64,
    pub entry_ts: f64,
    pub entry_fee_bps: f64,
    pub leader_entry_mid: f64,
    pub leader_peak_mid: f64,
    pub basis_at_entry_bps: f64,
    pub expected_move_bps: f64,
    pub peak_mark_net_bps: f64,
    pub exit_attempts: u32,
    pub last_exit_attempt_ts: f64,
    /// measured catching-up lag at entry (adaptive time stop)
    pub tau_at_entry_sec: f64,
    /// net/fee PnL already booked by partial closes (used for the final round-trip verdict)
    pub realized_net_usd: f64,
    pub realized_fee_usd: f64,
    /// entry-time signal/cost snapshot, written verbatim to the trade CSV (shadow calibration)
    pub entry_leader_move_bps: f64,
    pub entry_disloc_bps: f64,
    pub entry_beta: f64,
    pub entry_exp_net_bps: f64,
    pub entry_book_rt_cost_bps: f64,
}

fn venue_key(v: VenueId) -> &'static str {
    v.key()
}

fn venue_from(s: &str) -> VenueId {
    if s == "entropy" {
        VenueId::Entropy
    } else {
        VenueId::Hedge
    }
}

impl ActivePosition {
    pub fn to_json(&self) -> Value {
        json!({
            "id": self.id,
            "follower": venue_key(self.follower),
            "leader": venue_key(self.leader),
            "side": self.side,
            "qty": self.qty,
            "entry_px": self.entry_px,
            "entry_ts": self.entry_ts,
            "entry_fee_bps": self.entry_fee_bps,
            "leader_entry_mid": self.leader_entry_mid,
            "leader_peak_mid": self.leader_peak_mid,
            "basis_at_entry_bps": self.basis_at_entry_bps,
            "expected_move_bps": self.expected_move_bps,
            "peak_mark_net_bps": self.peak_mark_net_bps,
            "exit_attempts": self.exit_attempts,
            "last_exit_attempt_ts": self.last_exit_attempt_ts,
            "tau_at_entry_sec": self.tau_at_entry_sec,
            "realized_net_usd": self.realized_net_usd,
            "realized_fee_usd": self.realized_fee_usd,
            "entry_leader_move_bps": self.entry_leader_move_bps,
            "entry_disloc_bps": self.entry_disloc_bps,
            "entry_beta": self.entry_beta,
            "entry_exp_net_bps": self.entry_exp_net_bps,
            "entry_book_rt_cost_bps": self.entry_book_rt_cost_bps,
        })
    }

    pub fn from_json(v: &Value) -> Option<ActivePosition> {
        let obj: &Map<String, Value> = v.as_object()?;
        let f = |k: &str| obj.get(k).and_then(Value::as_f64);
        Some(ActivePosition {
            id: obj.get("id").and_then(Value::as_u64).unwrap_or(0),
            follower: venue_from(obj.get("follower").and_then(Value::as_str)?),
            leader: venue_from(obj.get("leader").and_then(Value::as_str)?),
            side: obj.get("side").and_then(Value::as_i64)? as i32,
            qty: f("qty")?,
            entry_px: f("entry_px")?,
            entry_ts: f("entry_ts")?,
            entry_fee_bps: f("entry_fee_bps").unwrap_or(0.0),
            leader_entry_mid: f("leader_entry_mid").unwrap_or(0.0),
            leader_peak_mid: f("leader_peak_mid").unwrap_or(0.0),
            basis_at_entry_bps: f("basis_at_entry_bps").unwrap_or(0.0),
            expected_move_bps: f("expected_move_bps").unwrap_or(0.0),
            peak_mark_net_bps: f("peak_mark_net_bps").unwrap_or(0.0),
            exit_attempts: obj
                .get("exit_attempts")
                .and_then(Value::as_u64)
                .unwrap_or(0) as u32,
            last_exit_attempt_ts: f("last_exit_attempt_ts").unwrap_or(0.0),
            tau_at_entry_sec: f("tau_at_entry_sec").unwrap_or(0.0),
            realized_net_usd: f("realized_net_usd").unwrap_or(0.0),
            realized_fee_usd: f("realized_fee_usd").unwrap_or(0.0),
            entry_leader_move_bps: f("entry_leader_move_bps").unwrap_or(0.0),
            entry_disloc_bps: f("entry_disloc_bps").unwrap_or(0.0),
            entry_beta: f("entry_beta").unwrap_or(0.0),
            entry_exp_net_bps: f("entry_exp_net_bps").unwrap_or(0.0),
            entry_book_rt_cost_bps: f("entry_book_rt_cost_bps").unwrap_or(0.0),
        })
    }
}

/// Mutable lead-lag runtime state, owned by `Engine` in a `RefCell`.
#[derive(Debug)]
pub struct LeadLagState {
    pub estimator: LeadLagEstimator,
    pub pos: Option<ActivePosition>,
    pub next_id: u64,
    /// daily loss stop / manual emergency; blocks NEW entries only (exits keep running)
    pub halted: bool,
    pub consec_losses: i64,
    pub cooldown_until: f64,
    pub post_trade_until: f64,
    /// UTC day number (`floor(now / 86400)`)
    pub daily_day: i64,
    pub daily_realized_pnl: f64,
    pub daily_unrealized_pnl: f64,
    pub last_stats_log: f64,
    /// `(armed_since, side)` of the current impulse
    pub armed: Option<(f64, i32)>,
    pub trades: u64,
    pub wins: u64,
    pub fees_usd: f64,
    /// adopted an orphan chain position: flatten on the next evaluation
    pub force_flatten: bool,
    /// last matched path between book frame and decision (shadow latency columns)
    pub last_book_ts: f64,
    pub last_decided_ts: f64,
}

impl Default for LeadLagState {
    fn default() -> Self {
        LeadLagState {
            estimator: LeadLagEstimator::new(),
            pos: None,
            next_id: 1,
            halted: false,
            consec_losses: 0,
            cooldown_until: 0.0,
            post_trade_until: 0.0,
            daily_day: 0,
            daily_realized_pnl: 0.0,
            daily_unrealized_pnl: 0.0,
            last_stats_log: 0.0,
            armed: None,
            trades: 0,
            wins: 0,
            fees_usd: 0.0,
            force_flatten: false,
            last_book_ts: 0.0,
            last_decided_ts: 0.0,
        }
    }
}

impl LeadLagState {
    pub fn new() -> Self {
        Self::default()
    }

    /// `true` when the kill switch (daily loss / consecutive errors) blocks new entries.
    pub fn entries_halted(&self, now: f64) -> bool {
        self.halted || now < self.cooldown_until || now < self.post_trade_until
    }

    /// UTC-day rollover of the daily realized PnL.
    pub fn roll_day(&mut self, now: f64) {
        let day = (now / 86_400.0).floor() as i64;
        if day != self.daily_day {
            self.daily_day = day;
            self.daily_realized_pnl = 0.0;
        }
    }

    /// Book one exit fill's realized PnL and fees (called once per fill, partial or final).
    pub fn add_fill_realized(&mut self, net_usd: f64, fee_usd: f64) {
        self.daily_realized_pnl += net_usd;
        self.fees_usd += fee_usd;
    }

    /// Record a closed round trip: win/loss streak and cooldowns. The daily realized PnL and fees were
    /// already booked per fill via [`Self::add_fill_realized`]; `net_usd` is the CUMULATIVE net of the
    /// whole round trip (used only for the verdict and the daily kill switch).
    pub fn record_close(&mut self, cfg: &crate::config::LeadLagConf, net_usd: f64, now: f64) {
        self.trades += 1;
        if net_usd > 0.0 {
            self.wins += 1;
            self.consec_losses = 0;
            self.post_trade_until = now + cfg.post_trade_cooldown_sec;
        } else {
            self.consec_losses += 1;
            self.post_trade_until = now + cfg.post_loss_cooldown_sec;
            if cfg.max_consecutive_losses > 0 && self.consec_losses >= cfg.max_consecutive_losses {
                self.cooldown_until = now + cfg.loss_cooldown_sec;
                self.consec_losses = 0;
            }
        }
        if self.daily_realized_pnl + self.daily_unrealized_pnl <= -cfg.daily_loss_stop_usd {
            self.halted = true;
        }
    }

    /// Save the active position (or `null`) atomically.
    pub fn save(&self, path: &Path) {
        let body = match &self.pos {
            Some(p) => p.to_json(),
            None => Value::Null,
        };
        let text = serde_json::to_string(&body).unwrap_or_else(|_| "null".to_string());
        if let Err(e) = crate::csvw::write_atomic(path, &text) {
            crate::log_warning!(
                crate::logfmt::names::ENGINE,
                "[LL] cannot persist state %s: %s",
                path.display().to_string(),
                e.to_string()
            );
        }
    }

    /// Load a previous position (restart recovery).
    pub fn load(path: &Path) -> Option<ActivePosition> {
        let text = std::fs::read_to_string(path).ok()?;
        let v: Value = serde_json::from_str(&text).ok()?;
        if v.is_null() {
            None
        } else {
            ActivePosition::from_json(&v)
        }
    }
}

/// One CSV row (fields of docs/lead-lag-plan.md §5.4).
#[derive(Debug, Clone, Default)]
pub struct TradeRow {
    pub ts: f64,
    pub pos_id: u64,
    pub leader: String,
    pub follower: String,
    pub side: i32,
    pub exit_reason: String,
    pub qty: f64,
    pub entry_px: f64,
    pub exit_px: f64,
    pub hold_sec: f64,
    pub leader_move_bps: f64,
    pub disloc_at_entry_bps: f64,
    pub est_beta: f64,
    pub exp_net_bps: f64,
    pub book_rt_cost_bps: f64,
    pub entry_fee_bps: f64,
    pub exit_fee_bps: f64,
    pub gross_pnl_usd: f64,
    pub fee_usd: f64,
    pub net_pnl_usd: f64,
    pub net_pnl_bps: f64,
    pub daily_pnl_usd: f64,
    pub book_update_ts: f64,
    pub decided_ts: f64,
}

pub const TRADE_HEADER: &str = "ts,pos_id,leader,follower,side,exit_reason,qty,entry_px,exit_px,hold_sec,\
leader_move_bps,disloc_at_entry_bps,est_beta,exp_net_bps,book_rt_cost_bps,entry_fee_bps,exit_fee_bps,\
gross_pnl_usd,fee_usd,net_pnl_usd,net_pnl_bps,daily_pnl_usd,book_update_ts,decided_ts";

impl TradeRow {
    pub fn to_line(&self) -> String {
        [
            format!("{:.3}", self.ts),
            self.pos_id.to_string(),
            self.leader.clone(),
            self.follower.clone(),
            self.side.to_string(),
            self.exit_reason.clone(),
            format!("{}", self.qty),
            format!("{}", self.entry_px),
            format!("{}", self.exit_px),
            format!("{:.3}", self.hold_sec),
            format!("{:.3}", self.leader_move_bps),
            format!("{:.3}", self.disloc_at_entry_bps),
            format!("{:.4}", self.est_beta),
            format!("{:.3}", self.exp_net_bps),
            format!("{:.3}", self.book_rt_cost_bps),
            format!("{:.3}", self.entry_fee_bps),
            format!("{:.3}", self.exit_fee_bps),
            format!("{:.6}", self.gross_pnl_usd),
            format!("{:.6}", self.fee_usd),
            format!("{:.6}", self.net_pnl_usd),
            format!("{:.3}", self.net_pnl_bps),
            format!("{:.6}", self.daily_pnl_usd),
            format!("{:.3}", self.book_update_ts),
            format!("{:.3}", self.decided_ts),
        ]
        .join(",")
    }
}

/// Append one row; writes the header when the file does not exist yet.
pub fn append_trade(path: &Path, row: &TradeRow) {
    let new = !path.exists();
    let f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path);
    match f {
        Ok(mut f) => {
            if new {
                let _ = writeln!(f, "{TRADE_HEADER}");
            }
            let _ = writeln!(f, "{}", row.to_line());
        }
        Err(e) => {
            crate::log_warning!(
                crate::logfmt::names::ENGINE,
                "[LL] cannot write trade CSV %s: %s",
                path.display().to_string(),
                e.to_string()
            );
        }
    }
}

/// One settled impulse probe row (`ll-events-<SYM>.csv`) for offline calibration.
#[derive(Debug, Clone, PartialEq)]
pub struct EventRow {
    pub t0_ex: f64,
    pub leader: String,
    pub dir: i32,
    pub impulse_bps: f64,
    pub zscore: f64,
    pub disloc_bps: f64,
    pub follower_spread_bps: f64,
    pub cost_bps: f64,
    pub exec_latency_ms: f64,
    pub tau_ms: Option<f64>,
    /// follower move from `follow0` to `follow_entry` (bps, signed along `dir`)
    pub raw_at_entry_bps: f64,
    /// follower move from `follow_entry` to the horizon (bps, signed along `dir`)
    pub post_lat_bps: f64,
    pub beta: f64,
    pub hit: bool,
}

pub const EVENT_HEADER: &str = "t0_ex,leader,dir,impulse_bps,zscore,disloc_bps,follower_spread_bps,\
cost_bps,exec_latency_ms,tau_ms,raw_at_entry_bps,post_lat_bps,beta,hit";

impl EventRow {
    pub fn to_line(&self) -> String {
        let tau = match self.tau_ms {
            Some(ms) => format!("{ms:.1}"),
            None => String::new(),
        };
        [
            format!("{:.3}", self.t0_ex),
            self.leader.clone(),
            self.dir.to_string(),
            format!("{:.3}", self.impulse_bps),
            format!("{:.3}", self.zscore),
            format!("{:.3}", self.disloc_bps),
            format!("{:.3}", self.follower_spread_bps),
            format!("{:.3}", self.cost_bps),
            format!("{:.1}", self.exec_latency_ms),
            tau,
            format!("{:.3}", self.raw_at_entry_bps),
            format!("{:.3}", self.post_lat_bps),
            format!("{:.4}", self.beta),
            if self.hit { "1" } else { "0" }.to_string(),
        ]
        .join(",")
    }
}

/// Append one settled-probe row; writes the header once when the file does not exist yet.
pub fn append_event(path: &Path, row: &EventRow) {
    let new = !path.exists();
    if new {
        if let Some(dir) = path.parent() {
            if !dir.as_os_str().is_empty() {
                let _ = std::fs::create_dir_all(dir);
            }
        }
    }
    let f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path);
    match f {
        Ok(mut f) => {
            if new {
                let _ = writeln!(f, "{EVENT_HEADER}");
            }
            let _ = writeln!(f, "{}", row.to_line());
        }
        Err(e) => {
            crate::log_warning!(
                crate::logfmt::names::ENGINE,
                "[LL] cannot write event CSV %s: %s",
                path.display().to_string(),
                e.to_string()
            );
        }
    }
}
