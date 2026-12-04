//! The engine: `Engine` struct, ALL state fields, run mode and the file-path plan.
//! ARCHITECT-OWNED (complete). Behaviour lives in the submodules (each an `impl Engine` block):
//!
//! | file | owner | Python (engine.py) |
//! |---|---|---|
//! | `startup.rs` | F | `run`, `_run_inner` (229-346), `request_stop` (222-225), pair constants, task layout |
//! | `scan.rs` | F | `_strategy_loop`, `_schedule_poke`, `_skiplog`, `_blocked`, `_evaluate`, `_scan`, gate helpers (195-809) |
//! | `thresholds.rs` | F | `_inv_add_bps`, `_eff_threshold`, `_net_tol`, `_trade_net_tol` |
//! | `lots.rs` | F | lot book, `_leg_bounds`, `_reduce_bounds`, `_close_limit`, `_no_loss_cap`, `_entry_px`, `_lots_init` (933-1168) |
//! | `midline.rs` | F | rolling midline (2059-2169) |
//! | `caps.rs` | F | `_update_caps`, ledger, `_order_notional`, `_risk_snap`, `_risk_gate*` (811-922, 2183-2238) |
//! | `execute.rs` | G | `_execute_locked`, `_execute`, entropy-first, chase, close gap, `_send` (603-622, 1172-1601) |
//! | `hedge.rs` | G | unknown-outcome bookkeeping, `_maybe_hedge`, `_hedge` (1623-1829) |
//! | `reconcile.rs` | G | `_reconcile_*`, `_chain_confirmed`, `_reconcile_loop`, `maybe_resume` (1836-1991) |
//! | `riskloop.rs` | G | `_balance_loop`, `_risk_actions`, keepalive (2171-2347, 2528-2584) |
//! | `status.rs` | G | `_status_loop`, `session_pnl`, `_telemetry_loop` (553-568, 2586-2656) |
//! | `trades_csv.rs` | G | `CSV_HEADER`, `_log_csv` (102-106, 2658-2684) + Rust latency columns |
//! | `shutdown.rs` | G | shutdown sequence (348-366) |
//!
//! Spec: engine-1.md §2 (state table), §6 (concurrency), engine-3.md §1-§2, INDEX.md §2-§3.
//!
//! CONCURRENCY CONTRACT (INDEX.md §2 invariants; DESIGN.md "Threading model"):
//! * One thread. `Engine` is shared as `Rc<Engine>`; mutable state is in `RefCell`s.
//! * NEVER hold a `RefCell` borrow (`cfg`, `st`, a book) across an `.await`. Borrow, compute, drop.
//! * The synchronous spans of INDEX.md §2 invariant 1 (`_scan`, the fill-booking block of `_execute`,
//!   `_lots_sync`, `_apply_late_settlements`, every `lock_free -> try_acquire` pair) must contain no await.
//! * Venue locks are [`AsyncLock`]s (asyncio semantics). Lock order everywhere: Entropy, then Hedge.

pub mod caps;
pub mod execute;
pub mod hedge;
pub mod lots;
pub mod midline;
pub mod oneleg;
pub mod reconcile;
pub mod riskloop;
pub mod scan;
pub mod shutdown;
pub mod startup;
pub mod status;
pub mod thresholds;
pub mod trades_csv;

use crate::config::Config;
use crate::sizing::{Ledger, Weights};
use crate::sync::{AsyncLock, Event};
use crate::telemetry::Telemetry;
use crate::venue::{FrameStamp, MarginSnap, NotifyFn, Venue, VenueError, VenueId};
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::path::{Component, Path, PathBuf};
use std::rc::{Rc, Weak};

// =============================================================================================
// Constants (engine.py)
// =============================================================================================

/// engine.py:42
pub const ONE_LEG_WINDOW_SEC: f64 = 3600.0;
/// engine.py:107
pub const BALANCE_POLL_SEC: f64 = 30.0;
/// engine.py:108
pub const SHUTDOWN_SETTLE_SEC: f64 = 20.0;
/// engine.py:813
pub const CAP_STALE_SEC: f64 = 120.0;
/// engine.py:1836
pub const RECONCILE_GRACE_SEC: f64 = 5.0;
/// engine.py:1845
pub const RECONCILE_CONFIRM_SEC: f64 = 90.0;
/// engine.py:95 `_MARGIN_RX` (`re.I`, `re.search`), matched against `f"{err or ''} {status or ''}"`.
pub const MARGIN_RX: &str = r"(?i)margin|insufficient (balance|collateral|funds)|invalid-balance";
/// engine.py `_POST_ONLY_RX` (re.I, re.search) on `str(err or "")`.
pub const POST_ONLY_RX: &str = r"(?i)only post-only orders allowed";
/// engine.py `POST_ONLY_PAUSE_SEC`
pub const POST_ONLY_PAUSE_SEC: f64 = 60.0;
/// engine.py `POST_ONLY_WHY`
pub const POST_ONLY_WHY: &str = "post-only mode after a network upgrade";
/// Global `_skiplog` throttle (engine.py:523-527).
pub const SKIPLOG_EVERY_SEC: f64 = 2.0;
/// `recent_trades` deque maxlen (dashboard records).
pub const RECENT_TRADES_MAX: usize = 50;

/// Python exceptions inside the engine are represented by [`VenueError`] (class + message + repr).
pub type PyErr = VenueError;
/// `Result` of an engine path that can raise in Python.
pub type PyResult<T> = Result<T, PyErr>;

// =============================================================================================
// Mode and paths
// =============================================================================================

/// `--shadow` (default) or `--live --i-understand-real-money`. The mode switch lives in `main.rs`
/// (venue wrapping, path plan, log sink, .env); the engine itself runs the SAME code in both modes
/// (Python's `live = not record_only` paths are always on). The engine only consults the mode for the
/// trades-CSV latency columns (via [`PathPlan`]) and to start the mirror task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunMode {
    Shadow,
    Live,
}

impl RunMode {
    pub fn is_shadow(self) -> bool {
        self == RunMode::Shadow
    }
}

/// Every file the engine reads or writes, resolved once at startup.
///
/// LIVE: Python's relative paths (cwd = the bot directory, e.g. /opt/bot-tkn).
/// SHADOW: every WRITE goes under `--log-dir` (Python base names, except `trades-rs-<SYM>.csv` and
/// `engine-rs-<SYM>.log`); live files are only READ (midline seed, lots seed, ledger, weights, mirror).
#[derive(Debug, Clone, PartialEq)]
pub struct PathPlan {
    pub mode: RunMode,
    /// root of all shadow writes (SHADOW), the cwd-relative `logs` dir (LIVE)
    pub log_dir: PathBuf,
    /// the live bot directory (SHADOW reads); "." in LIVE
    pub live_dir: PathBuf,
    /// `_log_csv` target
    pub trades_csv: PathBuf,
    /// append `book_update_ts,decided_ts` columns (SHADOW only; LIVE writes exactly Python's file)
    pub trades_latency_cols: bool,
    /// `_lots_save` target (`lots-<SYM>.json`)
    pub lots_write: PathBuf,
    /// `_lots_init` source (SHADOW: the live bot's lots file, read-only)
    pub lots_read: PathBuf,
    /// lead-lag trade ledger (`ll-trades-<SYM>.csv` / shadow `ll-trades-rs-<SYM>.csv`)
    pub ll_trades_csv: PathBuf,
    /// lead-lag settled impulse probe log (`ll-events-<SYM>.csv`)
    pub ll_events_csv: PathBuf,
    /// lead-lag active-position state (`ll-state-<SYM>.json`)
    pub ll_state_json: PathBuf,
    pub ledger: Ledger,
    /// MinuteRecorder output
    pub recorder_csv: PathBuf,
    /// `_seed_midline_history` source (SHADOW: the LIVE minutes CSV, read-only)
    pub midline_seed_csv: PathBuf,
    /// `Telemetry(log_dir)`: bbo/legs/blocks-<SYM>.csv
    pub telemetry_dir: PathBuf,
    /// `sizing.weights_file` (re-read every balance poll; SHADOW reads the live one)
    pub weights_file: PathBuf,
    /// SHADOW: `<log-dir>/engine-rs-<SYM>.log`; LIVE: None (stderr)
    pub engine_log: Option<PathBuf>,
    /// SHADOW mirror inputs: the live trades CSV (watched) and the live lots file
    pub live_trades_csv: Option<PathBuf>,
    pub live_lots_json: Option<PathBuf>,
    /// SHADOW: the live console log (read by `compare` only)
    pub live_console_log: Option<PathBuf>,
}

/// `os.path.dirname(p) or "logs"` (engine.py:815-817, 933-935; telemetry dir engine.py:329).
fn dirname_or_logs(p: &str) -> PathBuf {
    match Path::new(p).parent() {
        Some(d) if !d.as_os_str().is_empty() => d.to_path_buf(),
        _ => PathBuf::from("logs"),
    }
}

/// Lexical normalisation (`.`/`..` folding) without touching the filesystem.
fn normalize(p: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for c in p.components() {
        match c {
            Component::ParentDir => {
                out.pop();
            }
            Component::CurDir => {}
            other => out.push(other.as_os_str()),
        }
    }
    out
}

impl PathPlan {
    /// Build the plan. `live_dir` = the live bot's working directory (`--live-dir`, default
    /// `/opt/bot-tkn`); `log_dir` = `--log-dir` (default `/opt/bot-tkn-rs/logs`).
    pub fn for_mode(mode: RunMode, cfg: &Config, live_dir: &Path, log_dir: &Path) -> Result<PathPlan, String> {
        let sym = cfg.symbol.clone();
        let logs_rel = dirname_or_logs(&cfg.trades_csv);
        match mode {
            RunMode::Live => {
                let ledger = logs_rel.join("margin_claims.json");
                let lots = logs_rel.join(format!("lots-{sym}.json"));
                Ok(PathPlan {
                    mode,
                    log_dir: logs_rel.clone(),
                    live_dir: PathBuf::from("."),
                    trades_csv: PathBuf::from(&cfg.trades_csv),
                    trades_latency_cols: false,
                    lots_write: lots.clone(),
                    lots_read: lots,
                    ll_trades_csv: logs_rel.join(format!("ll-trades-{sym}.csv")),
                    ll_events_csv: logs_rel.join(format!("ll-events-{sym}.csv")),
                    ll_state_json: logs_rel.join(format!("ll-state-{sym}.json")),
                    ledger: Ledger { claim_path: ledger.clone(), read_path: ledger, read_locks: true },
                    recorder_csv: PathBuf::from(&cfg.recorder_csv),
                    midline_seed_csv: PathBuf::from(&cfg.recorder_csv),
                    telemetry_dir: logs_rel,
                    weights_file: PathBuf::from(&cfg.weights_file),
                    engine_log: None,
                    live_trades_csv: None,
                    live_lots_json: None,
                    live_console_log: None,
                })
            }
            RunMode::Shadow => {
                let live = |rel: &str| -> PathBuf {
                    let p = Path::new(rel);
                    if p.is_absolute() {
                        p.to_path_buf()
                    } else {
                        live_dir.join(p)
                    }
                };
                let live_logs = if logs_rel.is_absolute() { logs_rel.clone() } else { live_dir.join(&logs_rel) };
                let rec_name = Path::new(&cfg.recorder_csv)
                    .file_name()
                    .map(|s| s.to_os_string())
                    .ok_or_else(|| format!("recorder.csv has no file name: {:?}", cfg.recorder_csv))?;
                let plan = PathPlan {
                    mode,
                    log_dir: log_dir.to_path_buf(),
                    live_dir: live_dir.to_path_buf(),
                    trades_csv: log_dir.join(format!("trades-rs-{sym}.csv")),
                    trades_latency_cols: true,
                    lots_write: log_dir.join(format!("lots-{sym}.json")),
                    lots_read: live_logs.join(format!("lots-{sym}.json")),
                    ll_trades_csv: log_dir.join(format!("ll-trades-rs-{sym}.csv")),
                    ll_events_csv: log_dir.join(format!("ll-events-{sym}.csv")),
                    ll_state_json: log_dir.join(format!("ll-state-{sym}.json")),
                    ledger: Ledger {
                        claim_path: log_dir.join("margin_claims.json"),
                        read_path: live_logs.join("margin_claims.json"),
                        read_locks: false,
                    },
                    recorder_csv: log_dir.join(rec_name),
                    midline_seed_csv: live(&cfg.recorder_csv),
                    telemetry_dir: log_dir.to_path_buf(),
                    weights_file: live(&cfg.weights_file),
                    engine_log: Some(log_dir.join(format!("engine-rs-{sym}.log"))),
                    live_trades_csv: Some(live(&cfg.trades_csv)),
                    live_lots_json: Some(live_logs.join(format!("lots-{sym}.json"))),
                    live_console_log: Some(live_logs.join(format!("console-{sym}.log"))),
                };
                plan.assert_shadow_safe()?;
                Ok(plan)
            }
        }
    }

    /// Paths this run may WRITE (telemetry files are derived from `telemetry_dir`).
    pub fn write_paths(&self) -> Vec<PathBuf> {
        let sym_files = ["bbo", "legs", "blocks"];
        let mut v = vec![
            self.trades_csv.clone(),
            self.lots_write.clone(),
            self.ll_trades_csv.clone(),
            self.ll_events_csv.clone(),
            self.ll_state_json.clone(),
            self.ledger.claim_path.clone(),
            self.recorder_csv.clone(),
        ];
        if let Some(l) = &self.engine_log {
            v.push(l.clone());
        }
        for f in sym_files {
            v.push(self.telemetry_dir.join(format!("{f}-*.csv")));
        }
        v
    }

    /// P0 guard for SHADOW mode: every write path is inside `log_dir`, nothing is written inside the
    /// live bot directory, and no output is named `console-*.log` (tools/alerts.py tails that glob).
    pub fn assert_shadow_safe(&self) -> Result<(), String> {
        if self.mode != RunMode::Shadow {
            return Ok(());
        }
        let abs = |p: &Path| -> PathBuf {
            let p = if p.is_absolute() {
                p.to_path_buf()
            } else {
                std::env::current_dir().unwrap_or_else(|_| PathBuf::from("/")).join(p)
            };
            normalize(&p)
        };
        let log_dir = abs(&self.log_dir);
        let live_dir = abs(&self.live_dir);
        if log_dir.starts_with(&live_dir) {
            return Err(format!("--log-dir {} is inside the live bot directory {}", log_dir.display(), live_dir.display()));
        }
        if let (Ok(a), Ok(b)) = (std::fs::canonicalize(&log_dir), std::fs::canonicalize(&live_dir)) {
            if a.starts_with(&b) {
                return Err(format!("--log-dir {} resolves inside the live bot directory {}", a.display(), b.display()));
            }
        }
        for w in self.write_paths() {
            let w = abs(&w);
            if !w.starts_with(&log_dir) {
                return Err(format!("shadow write path {} is outside --log-dir {}", w.display(), log_dir.display()));
            }
            let name = w.file_name().map(|s| s.to_string_lossy().to_string()).unwrap_or_default();
            if name.starts_with("console-") && name.ends_with(".log") {
                return Err(format!("shadow must not write a console-*.log file: {}", w.display()));
            }
        }
        if !self.trades_latency_cols {
            return Err("shadow trades CSV must carry the latency columns".to_string());
        }
        Ok(())
    }
}

// =============================================================================================
// Small value types
// =============================================================================================

/// Arb direction (`dkey`). Python evaluates `sell_entropy` first (buy = hedge, sell = entropy), then
/// `buy_entropy` (buy = entropy, sell = hedge); a strict `>` best-of-two keeps `sell_entropy` on ties.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Direction {
    SellEntropy = 0,
    BuyEntropy = 1,
}

impl Direction {
    /// `_scan` evaluation order.
    pub const ORDER: [Direction; 2] = [Direction::SellEntropy, Direction::BuyEntropy];
    pub fn as_str(self) -> &'static str {
        match self {
            Direction::SellEntropy => "sell_entropy",
            Direction::BuyEntropy => "buy_entropy",
        }
    }
    pub fn idx(self) -> usize {
        self as usize
    }
    /// `(buy, sell)` venues of this direction.
    pub fn legs(self) -> (VenueId, VenueId) {
        match self {
            Direction::SellEntropy => (VenueId::Hedge, VenueId::Entropy),
            Direction::BuyEntropy => (VenueId::Entropy, VenueId::Hedge),
        }
    }
    /// `"sell_entropy" if sell.key == "entropy" else "buy_entropy"` (engine.py:1180).
    pub fn of(sell: VenueId) -> Direction {
        if sell == VenueId::Entropy {
            Direction::SellEntropy
        } else {
            Direction::BuyEntropy
        }
    }
}

/// Third slot of a lot list: absent (legacy 2-field lot), `null`, or a hedge price.
/// Python: `l[2] if len(l) > 2 and l[2] else …` / `l[2] if len(l) > 2 else None`; JSON output differs
/// (`[q, p]` vs `[q, p, null]`), so the distinction is kept.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum LotH {
    Absent,
    Null,
    Px(f64),
}

impl LotH {
    /// `l[2] if len(l) > 2 else None`
    pub fn get(self) -> Option<f64> {
        match self {
            LotH::Px(v) => Some(v),
            _ => None,
        }
    }
    /// `len(l) > 2 and l[2]` (truthy hedge price)
    pub fn truthy(self) -> Option<f64> {
        crate::pyfmt::truthy(self.get())
    }
    /// `len(l) < 3`
    pub fn is_legacy(self) -> bool {
        matches!(self, LotH::Absent)
    }
}

/// One no-loss lot `[qty, entry_prem_bps, hedge_px_at_entry]` (engine-2.md §6.1).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Lot {
    /// Entropy base units, > 0
    pub qty: f64,
    /// `(e_px / h_px - 1) * 1e4` at entry
    pub prem: f64,
    pub h: LotH,
}

/// `_reconcile_pending[key] = (chain_val, first_seen_ts, last_traded_ts)` (engine.py:1933-1956).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PendingRead {
    pub chain: f64,
    pub first_seen: f64,
    /// compared with EXACT float equality against `v.last_traded_ts`
    pub last_traded_ts: f64,
}

/// `recent_trades` entry (`_record_trade`, engine.py:1594-1601; dashboard only).
#[derive(Debug, Clone, PartialEq)]
pub struct TradeRecord {
    pub ts: f64,
    pub direction: Direction,
    pub qty: f64,
    pub notional: f64,
    pub prem_bps: f64,
    pub exp: f64,
    /// None when unresolved
    pub fill: Option<f64>,
    pub status: String,
    pub ok: bool,
}

/// What triggered an evaluation, carried into the execution for the latency columns.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct EvalCtx {
    /// The newest book frame applied before the strategy woke (None: no frame yet / poke-only wake).
    pub trigger: Option<FrameStamp>,
    /// `clock::now()` right after `_scan` returned the plan.
    pub decided_ts: f64,
    /// `close_need` of `_execute` (`_scan_need` of the chosen direction): a take-profit close's lot profit
    /// that its send bounds keep; None = exit_min_edge_bps.
    pub close_need: Option<f64>,
}

/// Engine-owned per-venue fields that Python stores on the venue objects (`v.position`, ...).
#[derive(Debug, Clone, PartialEq)]
pub struct VenueState {
    /// signed base units; IEEE -0.0 is kept (Q-negzero)
    pub position: f64,
    /// session-local USD bookkeeping
    pub cash: f64,
    pub volume_usd: f64,
    /// bumped by every execution (even with zero fills), hedge, close-gap fill, late settlement
    pub last_traded_ts: f64,
    /// conf cap at start, 0.0 after "DYNAMIC CAPS", then `_update_caps`
    pub cap_usd: f64,
    pub equity: Option<f64>,
    /// HL: None on the portfolio path (display only)
    pub free: Option<f64>,
    pub start_equity: Option<f64>,
    /// last `fetch_margin()` (may be set to None); the top-up path replaces it
    pub margin: Option<MarginSnap>,
}

impl VenueState {
    pub fn new(cap_usd: f64) -> Self {
        VenueState {
            position: 0.0,
            cash: 0.0,
            volume_usd: 0.0,
            last_traded_ts: 0.0,
            cap_usd,
            equity: None,
            free: None,
            start_equity: None,
            margin: None,
        }
    }
}

/// All mutable engine state (engine-1.md §2 table, engine-3.md §2), Python names without the underscore.
/// Per-venue dicts keyed by venue key are `[T; 2]` indexed by [`VenueId::idx`] (Python `dict.get(key,
/// default)` == the array default). Fields marked SHADOW are Rust-only.
#[derive(Debug, Clone)]
pub struct EngineState {
    // ---- per-venue engine-owned fields ----
    pub v: [VenueState; 2],
    // ---- midline ----
    /// `_prem_hist` deque[(ts, bps)]
    pub prem_hist: VecDeque<(f64, f64)>,
    pub sell_hist: VecDeque<(f64, f64)>,
    pub buy_hist: VecDeque<(f64, f64)>,
    pub midline_next: f64,
    pub midline_ready: bool,
    /// `_dev_hist` deque[(ts, |premium - midline| bps)] for the rolling band
    pub dev_hist: VecDeque<(f64, f64)>,
    /// `_band_floor`: the configured (upper, lower) band is the rolling band's floor
    pub band_floor: (f64, f64),
    /// `_band_log_next`: next hourly `[BAND] unchanged` line
    pub band_log_next: f64,
    // ---- lifecycle ----
    pub markets_ready: bool,
    // ---- halts / counters ----
    pub halted: bool,
    /// Set by `check_startup_fee_guard` when configured `taker_fee_bps` < live venue taker fee:
    /// refuses new opens in both strategies while still allowing reducing closes / exits.
    pub fee_guard_block_opens: bool,
    pub resume_at: Option<f64>,
    pub consec_errors: i64,
    pub one_leg_events: i64,
    pub one_leg_ts: VecDeque<f64>,
    /// first-attempt hedge misses (opening pause, 11-13)
    pub hedge_miss_ts: VecDeque<f64>,
    /// no opening slice before this wall time (opening pause, 11-13)
    pub open_pause_until: f64,
    /// cooldown anchor (set at the start AND the end of `_execute`)
    pub last_trade_ts: f64,
    pub trades: i64,
    pub hedges: i64,
    pub total_exp_edge: f64,
    pub total_fill_edge: f64,
    pub start_ts: f64,
    // ---- strategy ----
    /// ONE global throttle for every skip message
    pub last_skiplog: f64,
    /// `loop.time()` (monotonic) of the earliest pending poke
    pub poke_due: Option<f64>,
    /// `_armed[dkey]` indexed by [`Direction::idx`]
    pub armed: [Option<f64>; 2],
    /// `_scan_need[dkey]` indexed by [`Direction::idx`]: the lot profit the send bounds of the slice the last
    /// `_scan` chose must keep (None = exit_min_edge_bps; a take-profit close: `tp_close_need`)
    pub scan_need: [Option<f64>; 2],
    // ---- lots ----
    pub lots: Vec<Lot>,
    /// +1 long Entropy, -1 short, 0 none
    pub lots_side: i64,
    /// suspends `_lots_sync` while a close gap is settled
    pub lots_hold: bool,
    // ---- caps / sizing ----
    pub cap_logged: Option<f64>,
    /// `_eq_ok_ts.get(key, 0.0)`
    pub eq_ok_ts: [f64; 2],
    pub cap_stale_logged: bool,
    /// created lazily in Python via getattr; never reset
    pub hard_cap_logged: bool,
    pub weights: Option<Weights>,
    pub order_logged: Option<f64>,
    // ---- risk ----
    pub risk_block_until: f64,
    /// `_topup_ts.get(key, 0.0)`
    pub topup_ts: [f64; 2],
    /// `_risk_once` throttle
    pub risk_logged: HashMap<String, f64>,
    // ---- pair constants (set at startup) ----
    /// `10 ** -min(size_decimals)` (initial 1e-4)
    pub step: f64,
    /// initial 0.0
    pub min_base: f64,
    /// initial 10.0
    pub min_notional: f64,
    pub mtm_baseline: Option<f64>,
    // ---- rate budget / pauses / outages ----
    /// send timestamps of the last 60 s
    pub sends: [VecDeque<f64>; 2],
    pub venue_limited_until: [f64; 2],
    /// `_venue_limited_why` (engine.py live 11-02): reason of the last pause per venue
    pub venue_limited_why: [String; 2],
    /// down-since ts (None = up)
    pub venue_down: [Option<f64>; 2],
    pub venue_probe_at: [f64; 2],
    pub venue_fetch_fails: [i64; 2],
    // ---- unknown outcomes / reconcile ----
    pub unresolved_ts: [Option<f64>; 2],
    /// `(coi, is_buy)` in insertion order; empty == key absent
    pub unresolved_orders: [Vec<(i64, bool)>; 2],
    pub reconcile_pending: [Option<PendingRead>; 2],
    // ---- misc ----
    pub recent_trades: VecDeque<TradeRecord>,
    pub no_open_windows: Vec<(u32, u32)>,
    pub no_trade_windows: Vec<(u32, u32)>,
    pub no_trade_logged: bool,
    pub window_logged: bool,
    // ---- SHADOW / latency (Rust-only) ----
    /// newest frame applied by either feed (set by the notify callback)
    pub last_frame: Option<FrameStamp>,
    /// bumped when an execution starts, a hedge send starts, or reconcile adopts a position; the
    /// mirror applies a snapshot only if it did not change while the snapshot was being read
    pub exec_seq: u64,
}

impl EngineState {
    /// `Engine.__init__` initial values (engine.py:111-193). `caps` = the venues' conf caps.
    pub fn new(caps: [f64; 2], start_ts: f64, no_open_windows: Vec<(u32, u32)>, no_trade_windows: Vec<(u32, u32)>) -> Self {
        EngineState {
            v: [VenueState::new(caps[0]), VenueState::new(caps[1])],
            prem_hist: VecDeque::new(),
            sell_hist: VecDeque::new(),
            buy_hist: VecDeque::new(),
            midline_next: 0.0,
            midline_ready: false,
            dev_hist: VecDeque::new(),
            band_floor: (0.0, 0.0),
            band_log_next: 0.0,
            markets_ready: false,
            halted: false,
            fee_guard_block_opens: false,
            resume_at: None,
            consec_errors: 0,
            one_leg_events: 0,
            one_leg_ts: VecDeque::new(),
            hedge_miss_ts: VecDeque::new(),
            open_pause_until: 0.0,
            last_trade_ts: 0.0,
            trades: 0,
            hedges: 0,
            total_exp_edge: 0.0,
            total_fill_edge: 0.0,
            start_ts,
            last_skiplog: 0.0,
            poke_due: None,
            armed: [None, None],
            scan_need: [None, None],
            lots: Vec::new(),
            lots_side: 0,
            lots_hold: false,
            cap_logged: None,
            eq_ok_ts: [0.0, 0.0],
            cap_stale_logged: false,
            hard_cap_logged: false,
            weights: None,
            order_logged: None,
            risk_block_until: 0.0,
            topup_ts: [0.0, 0.0],
            risk_logged: HashMap::new(),
            step: 1e-4,
            min_base: 0.0,
            min_notional: 10.0,
            mtm_baseline: None,
            sends: [VecDeque::new(), VecDeque::new()],
            venue_limited_until: [0.0, 0.0],
            venue_limited_why: [String::new(), String::new()],
            venue_down: [None, None],
            venue_probe_at: [0.0, 0.0],
            venue_fetch_fails: [0, 0],
            unresolved_ts: [None, None],
            unresolved_orders: [Vec::new(), Vec::new()],
            reconcile_pending: [None, None],
            recent_trades: VecDeque::with_capacity(RECENT_TRADES_MAX),
            no_open_windows,
            no_trade_windows,
            no_trade_logged: false,
            window_logged: false,
            last_frame: None,
            exec_seq: 0,
        }
    }
}

/// Startup failure, mapped by `main` to Python's exit behaviour (main.py:147-156):
/// `Runtime` -> stderr `startup error: {msg}`, exit 1; `Other` -> traceback-shaped stderr, exit 1.
#[derive(Debug, Clone, PartialEq)]
pub enum StartupError {
    Runtime(String),
    Other(VenueError),
}

impl From<VenueError> for StartupError {
    fn from(e: VenueError) -> Self {
        if e.is_runtime() {
            StartupError::Runtime(e.msg)
        } else {
            StartupError::Other(e)
        }
    }
}

// =============================================================================================
// The engine
// =============================================================================================

/// `Engine(cfg)` (engine.py:111-193). Shared as `Rc<Engine>`; tasks hold clones.
pub struct Engine {
    /// shared mutable config (`cfg.midline_bps` is mutated by the midline code)
    pub cfg: RefCell<Config>,
    pub mode: RunMode,
    pub paths: PathPlan,
    /// `[entropy, hedge]` in Python dict order. In SHADOW these are `shadow::ShadowVenue` wrappers.
    pub venues: [Rc<dyn Venue>; 2],
    pub st: RefCell<EngineState>,
    /// `_venue_locks` (`_vlock(key)`), pre-created
    pub locks: [Rc<AsyncLock>; 2],
    /// global stop (SIGINT/SIGTERM -> `request_stop`)
    pub stop: Rc<Event>,
    /// "re-evaluate now" (strategy loop)
    pub update_evt: Rc<Event>,
    /// "reconcile soon"
    pub reconcile_evt: Rc<Event>,
    /// stops the feeds; set only at the END of shutdown (created in `_run_inner` in Python)
    pub feed_stop: Rc<Event>,
    /// `Telemetry` (created in `_run_inner`)
    pub telemetry: RefCell<Option<Telemetry>>,
    /// `recorder.rows_written` for the status line (None when there is no recorder)
    pub recorder_rows: RefCell<Option<Rc<Cell<u64>>>>,
    /// `_exec_tasks`: in-flight `_execute_locked` tasks
    pub exec_tasks: RefCell<Vec<tokio::task::JoinHandle<()>>>,
    /// weak self, for callbacks (notify) that must not keep the engine alive
    pub me: RefCell<Weak<Engine>>,
    /// SHADOW: mirror settings (set by `main` after `new`); `start_tasks` spawns the mirror when Some.
    /// Always None in LIVE mode.
    pub mirror_cfg: RefCell<Option<crate::shadow::MirrorConfig>>,
    /// SHADOW: the live-log harness (midline mirror + live in-flight guard of the mirror, DESIGN §12.24);
    /// set by `main` after `new`, started by `start_tasks`. Always None in LIVE mode.
    pub harness: RefCell<Option<crate::shadow::Harness>>,
    /// `--preflight` (Rust only): stop after the key/identity checks and the strict position read.
    pub preflight: std::cell::Cell<bool>,
    /// Lead-lag runtime state (estimator, active follower position, circuit breakers).
    pub ll: RefCell<crate::lead_lag::LeadLagState>,
}

impl Engine {
    /// Construct (no I/O). Python raises out of `__init__` on a bad window spec (`parse_windows`).
    pub fn new(cfg: Config, mode: RunMode, paths: PathPlan, entropy: Rc<dyn Venue>, hedge: Rc<dyn Venue>) -> Result<Rc<Engine>, StartupError> {
        let no_open = scan::parse_windows(&cfg.no_open_windows_et).map_err(|e| StartupError::Other(VenueError::new("ValueError", e)))?;
        let no_trade = scan::parse_windows(&cfg.no_trade_windows_et).map_err(|e| StartupError::Other(VenueError::new("ValueError", e)))?;
        let caps = [entropy.conf_cap_usd(), hedge.conf_cap_usd()];
        let mut st = EngineState::new(caps, crate::clock::now(), no_open, no_trade);
        st.band_floor = (cfg.upper_bps, cfg.lower_bps);
        let eng = Rc::new(Engine {
            cfg: RefCell::new(cfg),
            mode,
            paths,
            venues: [entropy, hedge],
            st: RefCell::new(st),
            locks: [AsyncLock::new(), AsyncLock::new()],
            stop: Event::new(),
            update_evt: Event::new(),
            reconcile_evt: Event::new(),
            feed_stop: Event::new(),
            telemetry: RefCell::new(None),
            recorder_rows: RefCell::new(None),
            exec_tasks: RefCell::new(Vec::new()),
            me: RefCell::new(Weak::new()),
            mirror_cfg: RefCell::new(None),
            harness: RefCell::new(None),
            preflight: std::cell::Cell::new(false),
            ll: RefCell::new(crate::lead_lag::LeadLagState::new()),
        });
        *eng.me.borrow_mut() = Rc::downgrade(&eng);
        Ok(eng)
    }

    /// The venue object for `id`.
    pub fn v(&self, id: VenueId) -> &Rc<dyn Venue> {
        &self.venues[id.idx()]
    }
    pub fn entropy(&self) -> &Rc<dyn Venue> {
        &self.venues[0]
    }
    pub fn hedge(&self) -> &Rc<dyn Venue> {
        &self.venues[1]
    }
    /// `_vlock(key)`.
    pub fn lock(&self, id: VenueId) -> &Rc<AsyncLock> {
        &self.locks[id.idx()]
    }
    /// `_lock_free(_vlock(key))` (engine.py:418-427).
    pub fn lock_free(&self, id: VenueId) -> bool {
        self.locks[id.idx()].lock_free()
    }
    /// Copy of a venue's engine-owned position.
    pub fn position(&self, id: VenueId) -> f64 {
        self.st.borrow().v[id.idx()].position
    }

    /// The feeds' `notify` callback: `_update_evt.set()` + remember the frame stamp (latency columns).
    pub fn notify_fn(&self) -> NotifyFn {
        let me = self.me.borrow().clone();
        Rc::new(move |stamp: FrameStamp| {
            if let Some(eng) = me.upgrade() {
                eng.st.borrow_mut().last_frame = Some(stamp);
                // Lead-lag needs every BBO tick; `ll_on_book_stamp` is a no-op when disabled.
                if eng.cfg.borrow().lead_lag.enabled {
                    eng.ll_on_book_stamp(stamp.venue, stamp.recv_ts, stamp.ex_ts_ms);
                }
                eng.update_evt.set();
            }
        })
    }
}
