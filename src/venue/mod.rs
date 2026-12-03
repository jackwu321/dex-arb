//! Venue layer: the trait the engine uses, the shared result/data types, and the venue factory.
//! ARCHITECT-OWNED (complete). Implementations: [D] `hl.rs` + `hl_sign.rs`, [E] `lighter*.rs`,
//! [H] `crate::shadow::ShadowVenue` (wraps a real venue in SHADOW mode).
//!
//! Spec: INDEX.md §3.1 (trait + error semantics table) and §3.2 (book contract); venue-hl.md;
//! venue-lighter.md; engine-2.md §2.1 (result dicts); risk-io.md §4.1 (Leg / MarginSnap).
//!
//! Python duck-types both venues; here the engine-OWNED mutable venue fields (position, cash, volume_usd,
//! last_traded_ts, cap_usd, equity, free, start_equity, margin) live in `engine::VenueState`, NOT on the
//! venue. The venue keeps only market metadata, the book handle and exchange I/O state.
//!
//! Rules every implementation must keep (INDEX.md §3.1 table):
//! * Methods that are not `async` must not yield. Async methods are `#[async_trait(?Send)]` (single thread).
//! * `send_taker` never returns `Err` for exchange/HTTP problems; it returns a [`SendResult`]. `Err` is
//!   reserved for what Python RAISES (assert, unexpected body shapes in HL `_parse`, ...). `_send` and
//!   close-gap wrap `Err` into `send-failed`; `_hedge` does NOT (the error propagates).
//! * `err` prefixes are load-bearing: `RATE_LIMITED`, `STREAM_DOWN`, `HTTP 4xx:`, `signing failed:`.
//! * `unresolved == true` means the outcome is unknown: the engine must not hedge on it.
//! * In SHADOW mode no implementation is ever asked to write to an exchange: `ShadowVenue` intercepts
//!   `init_signer`, `set_leverage`, `send_taker`, `add_isolated_margin` and never forwards them.

pub mod hl;
pub mod hl_sign;
pub mod lighter;
pub mod lighter_account;
pub mod lighter_ffi;

use crate::book::SharedBook;
use crate::config::{Config, ConfVenueKind, VenueConf};
use crate::sync::{Event, NamedTask};
use async_trait::async_trait;
use std::fmt;
use std::path::PathBuf;
use std::rc::Rc;

// =============================================================================================
// Identity
// =============================================================================================

/// Engine-side venue identity. Python `venues = {"entropy": entropy, "hedge": hedge}`; iteration order is
/// ALWAYS Entropy, then Hedge ([`VenueId::ALL`]) — logs, reconcile gather and hedge sort ties depend on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum VenueId {
    Entropy = 0,
    Hedge = 1,
}

impl VenueId {
    /// Python dict order of `self.venues`.
    pub const ALL: [VenueId; 2] = [VenueId::Entropy, VenueId::Hedge];
    /// Index into `[T; 2]` per-venue arrays.
    pub fn idx(self) -> usize {
        self as usize
    }
    /// `v.key`: lock key, telemetry, ledger `venue` field.
    pub fn key(self) -> &'static str {
        match self {
            VenueId::Entropy => "entropy",
            VenueId::Hedge => "hedge",
        }
    }
    pub fn other(self) -> VenueId {
        match self {
            VenueId::Entropy => VenueId::Hedge,
            VenueId::Hedge => VenueId::Entropy,
        }
    }
}

/// `v.kind` ("hl" / "lighter"). Engine branches on it: `_chain_confirmed`, `_unknown_cleared_by_read`,
/// `_entry_px`, balance loop (Lighter reuses the margin read for equity).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VenueKind {
    Hl,
    Lighter,
}

impl VenueKind {
    pub fn as_str(self) -> &'static str {
        match self {
            VenueKind::Hl => "hl",
            VenueKind::Lighter => "lighter",
        }
    }
}

// =============================================================================================
// Results and data
// =============================================================================================

/// The `send_taker` "info" dict (engine-2.md §2.1, INDEX.md §3.1). Field semantics are Python's:
/// * `status`: verbatim (`filled`, `canceled`, `canceled-too-much-slippage`, `send-failed`, `skipped`,
///   `skipped-below-min`, `timeout`, `unknown`, `resting?`, `sent-unconfirmed`, HL poll statuses, and the
///   engine's `+chase` / `+chase-unresolved` suffixes).
/// * `filled_base`: base units, >= 0, cumulative for the order.
/// * `avg_px`: None for an HL poll result, a zero Lighter fill, skipped legs.
/// * `coi`: Lighter only (None on STREAM_DOWN). HL never sets it. Chase merges KEEP the first leg's coi
///   (`dict(info_lag, ...)`), which is what makes engine-2 C2-1 (double-applied late settlement) happen.
#[derive(Debug, Clone, PartialEq)]
pub struct SendResult {
    pub status: String,
    pub filled_base: f64,
    pub avg_px: Option<f64>,
    pub err: Option<String>,
    pub unresolved: bool,
    pub coi: Option<i64>,
}

impl SendResult {
    /// `{"status": "send-failed", "filled_base": 0.0, "avg_px": None, "err": err, "unresolved": False}`
    /// (engine.py:1210-1213, 1586-1592 wrap of a raised exception: `err = repr(e)`).
    pub fn send_failed(err: impl Into<String>) -> Self {
        SendResult {
            status: "send-failed".to_string(),
            filled_base: 0.0,
            avg_px: None,
            err: Some(err.into()),
            unresolved: false,
            coi: None,
        }
    }
    /// entropy-first `skipped` dict (engine.py:1366-1367) or `dict(skipped, status=...)`.
    pub fn skipped(status: &str) -> Self {
        SendResult { status: status.to_string(), filled_base: 0.0, avg_px: None, err: None, unresolved: false, coi: None }
    }
    /// `str(info.get("err", "")).startswith(("RATE_LIMITED", "STREAM_DOWN"))` (engine.py:1275).
    /// NB: `err = None` renders as `"None"` in Python, which does not match.
    pub fn is_rate_limited_or_stream_down(&self) -> bool {
        self.err.as_deref().is_some_and(|e| e.starts_with("RATE_LIMITED") || e.starts_with("STREAM_DOWN"))
    }
}

/// Lighter terminal order info from the account-orders stream (`venue_lighter.py:94-108`):
/// `{"status", "filled_base", "filled_quote", "avg_px": fq/fb if fb > 0 else None}`.
#[derive(Debug, Clone, PartialEq)]
pub struct TerminalInfo {
    pub status: String,
    pub filled_base: f64,
    pub filled_quote: f64,
    pub avg_px: Option<f64>,
}

/// `risk.Leg` (risk.py:33-47, frozen; risk-io.md §4.1). `venue` is "hl"/"lighter" (not the engine key).
/// Use the `with_*` helpers for `dataclasses.replace`.
#[derive(Debug, Clone, PartialEq)]
pub struct Leg {
    pub venue: String,
    pub symbol: String,
    /// +1 long, -1 short, 0 flat
    pub side: i32,
    /// absolute base size
    pub qty: f64,
    pub mark: f64,
    pub liq_px: Option<f64>,
    /// isolated collateral incl. uPnL (HL: marginUsed only, HL_ADD_UPNL = False)
    pub equity: f64,
    pub mmr: f64,
    pub liq_fee: f64,
}

impl Leg {
    /// `notional = qty * mark` (USD).
    pub fn notional(&self) -> f64 {
        self.qty * self.mark
    }
    /// A flat leg as built by the venues when there is no position (`Leg(venue, symbol, 0, 0, 0, None, 0, mmr[, liq_fee])`).
    pub fn flat(venue: &str, symbol: &str, mmr: f64, liq_fee: f64) -> Self {
        Leg { venue: venue.to_string(), symbol: symbol.to_string(), side: 0, qty: 0.0, mark: 0.0, liq_px: None, equity: 0.0, mmr, liq_fee }
    }
}

/// `risk.MarginSnap` (risk.py:50-57). `free` = venue free collateral (HL: spot USDC total - max(hold,
/// dex totalMarginUsed), floored at 0; Lighter: available_balance). `ts` = wall time of the read.
#[derive(Debug, Clone, PartialEq)]
pub struct MarginSnap {
    pub leg: Leg,
    pub free: f64,
    pub equity: f64,
    pub ts: f64,
}

/// An exception as Python would have raised it. `Display` = `str(e)`, [`VenueError::py_repr`] = `repr(e)`
/// (only prefixes are stable across languages; full repr parity is cosmetic, INDEX.md §4 hazard 13).
#[derive(Debug, Clone, PartialEq)]
pub struct VenueError {
    /// Python class name for `%r`: `RuntimeError`, `TimeoutError`, `ClientResponseError`,
    /// `ApiException`, `BadRequestException`, `ServiceException`, `AssertionError`, `KeyError`, ...
    pub class: String,
    pub msg: String,
    /// HTTP status when the error came from an HTTP response (aiohttp `.status`, SDK `ApiException.status`).
    pub status: Option<u16>,
}

impl VenueError {
    pub fn new(class: &str, msg: impl Into<String>) -> Self {
        VenueError { class: class.to_string(), msg: msg.into(), status: None }
    }
    /// `RuntimeError(msg)` — the only class main.py turns into `startup error: {e}`.
    pub fn runtime(msg: impl Into<String>) -> Self {
        Self::new("RuntimeError", msg)
    }
    /// `TimeoutError()` (asyncio.wait_for on Python 3.11+; repr `TimeoutError()`).
    pub fn timeout() -> Self {
        Self::new("TimeoutError", "")
    }
    pub fn http(class: &str, status: u16, msg: impl Into<String>) -> Self {
        VenueError { class: class.to_string(), msg: msg.into(), status: Some(status) }
    }
    pub fn is_runtime(&self) -> bool {
        self.class == "RuntimeError" || self.class == "HardLimitError"
    }
    /// Python `repr(e)`: `Class('msg')` or `Class()` when the message is empty.
    pub fn py_repr(&self) -> String {
        if self.msg.is_empty() {
            format!("{}()", self.class)
        } else {
            format!("{}({})", self.class, crate::pyfmt::repr_str(&self.msg))
        }
    }
}

impl fmt::Display for VenueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.msg)
    }
}

impl std::error::Error for VenueError {}

/// Which frame woke the strategy (decision-latency columns, DESIGN.md "Latency columns").
/// `recv_ts` = wall time (clock::now()) when the frame was applied; `ex_ts_ms` = exchange stamp if any
/// (HL `time`). Lighter frames carry no exchange time.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FrameStamp {
    pub venue: VenueId,
    pub recv_ts: f64,
    pub ex_ts_ms: Option<i64>,
}

/// The feeds' `notify` callback = engine `_update_evt.set` (+ records the [`FrameStamp`]).
/// Called after every applied book frame, a Lighter gap clear and every feed disconnect.
pub type NotifyFn = Rc<dyn Fn(FrameStamp)>;

/// Shared HTTP client (aiohttp `ClientSession(TCPConnector(keepalive_timeout=75, ttl_dns_cache=300))`).
/// Per-request timeouts are set by the callers (10 s for `/info`, `/exchange`, Lighter REST).
pub type HttpClient = reqwest::Client;

/// Build the shared HTTP client: rustls, idle keep-alive 75 s, no global timeout, and no proxy from the
/// environment (aiohttp `ClientSession` default `trust_env=False`; the Lighter SDK session in
/// `lighter::SignerClient` keeps honouring `HTTP(S)_PROXY` like its `trust_env=True`).
pub fn make_http_client() -> Result<HttpClient, VenueError> {
    reqwest::Client::builder()
        .no_proxy()
        // aiohttp 3.14.3 default `User-Agent` on Python 3.12 (reqwest sends none)
        .user_agent("Python/3.12 aiohttp/3.14.3")
        .pool_idle_timeout(std::time::Duration::from_secs(75))
        .build()
        .map_err(|e| VenueError::new("ClientError", e.to_string()))
}

// =============================================================================================
// The trait
// =============================================================================================

/// Duck-typed venue interface of the Python engine, made explicit (INDEX.md §3.1).
///
/// All methods take `&self`: market metadata loaded by `load_market` / signer state from `init_signer`
/// lives in `Cell`/`RefCell`/`OnceCell` inside the implementation, so venues can be shared as
/// `Rc<dyn Venue>` from construction on.
#[async_trait(?Send)]
pub trait Venue {
    // ---- identity / static after load_market -------------------------------------------------
    /// Engine identity (key = `id().key()`).
    fn id(&self) -> VenueId;
    /// `v.name` = `conf.label`: `ENTROPY` | `LIGHTER` (log tag, CSV buy_venue/sell_venue).
    fn name(&self) -> &str;
    fn kind(&self) -> VenueKind;
    /// `conf.symbol` (only the `pair ...` log line uses it).
    fn symbol(&self) -> &str;
    /// `conf.fee_bps` (0.1 / 0.0): the taker fee.
    fn fee_bps(&self) -> f64;
    /// `conf.maker_fee_bps` (default 0.0). v1 sends taker IOC only; kept for the lead-lag cost ledger.
    fn maker_fee_bps(&self) -> f64 {
        0.0
    }
    /// `conf.orders_per_min` (60 / 10).
    fn orders_per_min(&self) -> u32;
    /// `conf.cap_usd` at construction (the engine copies it into `VenueState.cap_usd`).
    fn conf_cap_usd(&self) -> f64;
    /// HL `szDecimals` (initial 0); Lighter `supported_size_decimals` (initial 4).
    fn size_decimals(&self) -> u32;
    /// HL `10**-szDecimals` (initial 0.0); Lighter `min_base_amount` (initial 0.0).
    fn min_base(&self) -> f64;
    /// HL 10.0 constant; Lighter `min_quote_amount` (initial 10.0).
    fn min_quote(&self) -> f64;
    /// The book; written only by this venue's feed task, read synchronously by everyone else.
    fn book(&self) -> SharedBook;

    // ---- startup -------------------------------------------------------------------------------
    /// Market metadata (HL perpDexs/meta; Lighter orderBooks + orderBookDetails with 3 retries).
    async fn load_market(&self) -> Result<(), VenueError>;
    /// Live effective taker fee in bps from exchange metadata when available (e.g. HL builder dex
    /// `growthMode` / `deployerFeeScale`). `Ok(None)` means no live fee check is defined for this
    /// venue. Default: `Ok(None)`.
    async fn fetch_live_taker_fee_bps(&self) -> Result<Option<f64>, VenueError> {
        Ok(None)
    }
    /// LIVE only. Synchronous (Lighter `CheckClient` does blocking network I/O, exactly like Python).
    fn init_signer(&self) -> Result<(), VenueError>;
    /// HL userRole check (agent of the account); Lighter no-op.
    async fn verify_identity(&self) -> Result<(), VenueError>;
    /// EXCHANGE WRITE (Lighter consumes a nonce). HL "decrease leverage" refusal sets `leverage_pending`.
    async fn set_leverage(&self, lev: u32) -> Result<(), VenueError>;
    /// HL only (`leverage_pending`); Lighter always None.
    fn leverage_pending(&self) -> Option<u32>;
    /// Spawn feed tasks on the current LocalSet: HL `book-entropy`; Lighter `book-hedge` and, when
    /// `live`, `acct-hedge` (account-orders settlement stream). `feed_stop` is the engine's `feed_stop`.
    fn start_tasks(&self, feed_stop: Rc<Event>, notify: NotifyFn, live: bool) -> Vec<NamedTask>;
    /// Gate G2: HL `account is not None`; Lighter account stream `ready` is set.
    fn ready_to_trade(&self) -> bool;

    // ---- trading ---------------------------------------------------------------------------------
    /// Pure. HL 5-sig-fig / (6 - szDecimals) rule; Lighter `price_decimals` grid. Directional.
    fn px_round(&self, px: f64, round_up: bool) -> f64;
    /// IOC taker (HL limit IOC; Lighter MARKET IOC with avg-price protection). See module docs.
    async fn send_taker(&self, is_buy: bool, qty: f64, limit_px: f64, reduce_only: bool) -> Result<SendResult, VenueError>;
    /// Signed base position. Errors drive the outage state machine (3 fails -> DOWN).
    async fn fetch_position(&self) -> Result<f64, VenueError>;
    async fn fetch_margin(&self) -> Result<Option<MarginSnap>, VenueError>;
    /// `(equity, free)`; HL portfolio path gives `free = None`.
    async fn fetch_equity(&self) -> Result<Option<(f64, Option<f64>)>, VenueError>;
    /// MONEY MOVEMENT. Raises (Err) on any failure including an unknown outcome.
    async fn add_isolated_margin(&self, usd: f64) -> Result<(), VenueError>;
    /// `engine._entry_px` venue part (engine.py:1102-1120): HL clearinghouseState `entryPx`, Lighter
    /// `avg_entry_price`; `Ok(None)` when no position / zero. The engine logs errors.
    async fn entry_px(&self) -> Result<Option<f64>, VenueError>;
    /// Lighter terminal-cache lookup (512 entries, first-insertion eviction, never consumed); HL: None.
    fn late_settlement(&self, coi: i64) -> Option<TerminalInfo>;
    /// Keep-alive ping; never fails (errors logged at DEBUG).
    async fn warm_http(&self);
    /// HL no-op; Lighter closes the SDK HTTP client.
    async fn close(&self);
}

/// Options only the Lighter venue needs.
#[derive(Debug, Clone)]
pub struct LighterOptions {
    /// Path of the Go signer shared library shipped with lighter-python a38b640
    /// (box: `.venv/lib/python3.12/site-packages/lighter/signers/lighter-signer-linux-amd64.so`).
    /// Only opened by `init_signer` (LIVE).
    pub signer_lib: PathBuf,
}

/// `Engine._make_venue(vc)` (engine.py:239-245) for the supported kinds. Builds the REAL venue; SHADOW mode
/// wraps the result with `crate::shadow::ShadowVenue` (see `main.rs`). `use_bbo` replaces the Python
/// class attribute `HLVenue.use_bbo = cfg.use_bbo` set in `Engine.__init__` (engine.py:192).
pub fn make_venue(
    id: VenueId,
    conf: &VenueConf,
    cfg: &Config,
    http: &HttpClient,
    lighter: &LighterOptions,
) -> Result<Rc<dyn Venue>, VenueError> {
    match conf.kind {
        ConfVenueKind::Lighter => Ok(Rc::new(lighter::LighterVenue::new(
            id,
            conf.clone(),
            http.clone(),
            cfg.settle_timeout_sec,
            lighter.clone(),
        ))),
        ConfVenueKind::Hl => Ok(Rc::new(hl::HlVenue::new(
            id,
            conf.clone(),
            cfg.hl_api_url.clone(),
            cfg.hl_ws_url.clone(),
            http.clone(),
            cfg.settle_timeout_sec,
            cfg.use_bbo,
        ))),
        ConfVenueKind::Variational => Err(VenueError::runtime("variational venue is not ported (not used by TKN)")),
    }
}
