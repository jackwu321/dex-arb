//! [E] Lighter hedge venue (`entropy_arb/venue_lighter.py` `LighterVenue`) + the lighter-python SDK
//! subset it relies on (`SignerClient`, `OptimisticNonceManager`, `TransactionApi.send_tx/next_nonce`,
//! `RootApi.status`).
//!
//! Spec: venue-lighter.md §1 (constants), §2 (result contract + err strings), §4 (LighterVenue: ctor,
//! `_get`, load_market with 3 margin-fraction retries, init_signer, start_tasks, ready_to_trade, warm_http,
//! px_round, `_next_coi`, late_settlement, send_taker + `_send_taker_coi` decision table A-F, nonce
//! rollback/resync, set_leverage, `_account`, fetch_* , add_isolated_margin (int(usd*1e6) TRUNCATION)),
//! §5 concurrency, §7 SDK internals (nonce decorator, auth token, HTTP layer, exception text formats),
//! §10 endpoints, §11 logs, §13 quirks, CL-1..CL-5; INDEX.md §3.1. Logger `lighter`.
//!
//! LIVE writes: `POST /api/v1/sendTx` (form: tx_type, tx_info) for orders, leverage, margin. SHADOW never
//! calls them (ShadowVenue intercepts) and never loads the Go library.
//!
//! Injection points (the Python tests monkeypatch attributes; Rust makes them explicit):
//! * [`LighterSdk`]: everything the venue asks of the SDK `SignerClient` (orders, leverage, margin, nonce
//!   repair, keep-warm, auth token). Production = [`SignerClient`] (Go FFI + SDK HTTP session); tests
//!   install a fake with [`LighterVenue::set_sdk`].
//! * [`RestGet`]: the venue's own public REST reads (`_get`). Production = [`ReqwestRest`] on the engine's
//!   HTTP client; tests use [`LighterVenue::set_rest`].
//! * [`LighterTiming`]: the module constants the tests shrink.

use crate::book::SharedBook;
use crate::clock;
use crate::config::{LighterProfile, VenueConf};
use crate::feeds::lighter::LighterBookFeed;
use crate::feeds::{default_connector, Backoff, SharedConnector};
use crate::logfmt::names;
use crate::pyfmt::{self, PyArg};
use crate::sync::{spawn_named, AsyncLock, Event, NamedTask};
use crate::venue::lighter_account::{AccountFeedTiming, AccountOrdersFeed, AccountOrdersShared, AuthTokenFn, Watch};
use crate::venue::lighter_ffi::{consts, resolve_lib_path, CreateOrderArgs, GoSigner, SignedTx};
use crate::venue::{HttpClient, Leg, LighterOptions, MarginSnap, NotifyFn, SendResult, TerminalInfo, Venue, VenueError, VenueId, VenueKind};
use crate::{log_debug, log_info, log_warning};
use async_trait::async_trait;
use serde_json::Value;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::Future;
use std::rc::Rc;
use std::time::Duration;

/// venue_lighter.py:50
pub const REST_TIMEOUT_SEC: f64 = 10.0;
/// venue_lighter.py:51 (outer bound around sign + sendTx of an order)
pub const SEND_TIMEOUT_SEC: f64 = 3.0;
/// venue_lighter.py:52
pub const STREAM_WAIT_SEC: f64 = 1.0;
/// venue_lighter.py:441 (`NONCE_RESYNC_TIMEOUT`)
pub const NONCE_RESYNC_TIMEOUT_SEC: f64 = 5.0;
/// venue_lighter.py:472, 525
pub const LEVERAGE_MARGIN_TIMEOUT_SEC: f64 = 10.0;
/// venue_lighter.py:315
pub const KEEPALIVE_TIMEOUT_SEC: f64 = 5.0;
/// SDK rest.py:147 internal HTTP timeout (the venue's outer timeouts are the effective bounds).
pub const SDK_HTTP_TIMEOUT_SEC: f64 = 300.0;
/// aiohttp default `keepalive_timeout` of the SDK session (why `warm_http` exists).
pub const SDK_KEEPALIVE_SEC: f64 = 15.0;
/// sdk configuration / api_client default `User-Agent`.
pub const SDK_USER_AGENT: &str = "OpenAPI-Generator/1.0.0/python";
/// STREAM_DOWN error text (venue_lighter.py:352).
pub const STREAM_DOWN_ERR: &str = "STREAM_DOWN: account orders stream not ready";

/// Timeouts the Python tests monkeypatch (STREAM_WAIT_SEC, NONCE_RESYNC_TIMEOUT, wait_for shrink).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LighterTiming {
    pub send_timeout: f64,
    pub stream_wait: f64,
    pub nonce_resync_timeout: f64,
    pub leverage_margin_timeout: f64,
    pub keepalive_timeout: f64,
    /// `load_market` margin-fraction retry sleep unit: `asyncio.sleep(2.0 * (attempt + 1))`.
    pub margin_retry_unit: f64,
    /// Account-orders stream timings (AUTH_REFRESH_SEC / REFRESH_IDLE_SEC / REFRESH_POLL_SEC).
    pub account_feed: AccountFeedTiming,
}

impl Default for LighterTiming {
    fn default() -> Self {
        LighterTiming {
            send_timeout: SEND_TIMEOUT_SEC,
            stream_wait: STREAM_WAIT_SEC,
            nonce_resync_timeout: NONCE_RESYNC_TIMEOUT_SEC,
            leverage_margin_timeout: LEVERAGE_MARGIN_TIMEOUT_SEC,
            keepalive_timeout: KEEPALIVE_TIMEOUT_SEC,
            margin_retry_unit: 2.0,
            account_feed: AccountFeedTiming::default(),
        }
    }
}

/// Market metadata from `load_market` (venue_lighter.py:216-261).
#[derive(Debug, Clone, PartialEq)]
pub struct LighterMarket {
    pub market_id: i64,
    /// `supported_price_decimals`
    pub price_decimals: u32,
    /// `supported_size_decimals`
    pub size_decimals: u32,
    /// `float(min_base_amount)`
    pub min_base: f64,
    /// `float(min_quote_amount)`
    pub min_quote: f64,
    /// `maintenance_margin_fraction / 1e4`
    pub mmf: f64,
    /// `liquidation_fee / 1e4` (units unverified, O1)
    pub liq_fee: f64,
}

/// SDK `ApiException` family (exceptions.py:133-168). `Display` = `str(e)`:
/// `"(<status>)\nReason: <reason>\n[HTTP response headers: ...\n]HTTP response body: <body>\n"`.
#[derive(Debug, Clone, PartialEq)]
pub struct ApiException {
    /// `BadRequestException` (400), `UnauthorizedException` (401), `ForbiddenException` (403),
    /// `NotFoundException` (404), `ServiceException` (5xx), `ApiException` (other, incl. 429/405, status 0).
    pub class: String,
    pub status: u16,
    pub reason: String,
    /// `str(data or body)`; empty = no `HTTP response body:` line (`if self.data or self.body`).
    pub body: String,
    /// Rendered `CIMultiDictProxy` of the response headers (`None` = no headers line). Header names are
    /// lower-case here (the `http` crate normalises them; aiohttp keeps the server's case) — cosmetic.
    pub headers: Option<String>,
}

impl ApiException {
    /// The SDK class for an HTTP status (`ApiException.from_response`).
    pub fn class_for_status(status: u16) -> &'static str {
        match status {
            400 => "BadRequestException",
            401 => "UnauthorizedException",
            403 => "ForbiddenException",
            404 => "NotFoundException",
            500..=599 => "ServiceException",
            _ => "ApiException",
        }
    }
}

impl std::fmt::Display for ApiException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "({})\nReason: {}\n", self.status, self.reason)?;
        if let Some(h) = &self.headers {
            writeln!(f, "HTTP response headers: {h}")?;
        }
        if !self.body.is_empty() {
            writeln!(f, "HTTP response body: {}", self.body)?;
        }
        Ok(())
    }
}

/// What a raised SDK call looks like to the venue (`except Exception as e` paths of §4.12).
#[derive(Debug, Clone, PartialEq)]
pub enum SdkError {
    Api(ApiException),
    /// the venue's `wait_for` timeout (`TimeoutError`)
    Timeout,
    /// aiohttp connection errors, pydantic validation on a 200 body, `Exception(tx_info)` from send_tx, ...
    Other { class: String, msg: String },
}

impl SdkError {
    pub fn other(class: &str, msg: impl Into<String>) -> Self {
        SdkError::Other { class: class.to_string(), msg: msg.into() }
    }
    /// `getattr(e, "status", None)`
    pub fn status(&self) -> Option<u16> {
        match self {
            SdkError::Api(a) => Some(a.status),
            _ => None,
        }
    }
    /// `type(e).__name__`
    pub fn class(&self) -> &str {
        match self {
            SdkError::Api(a) => &a.class,
            SdkError::Timeout => "TimeoutError",
            SdkError::Other { class, .. } => class,
        }
    }
    /// `str(e)` (`TimeoutError()` -> `""`).
    pub fn py_str(&self) -> String {
        match self {
            SdkError::Api(a) => a.to_string(),
            SdkError::Timeout => String::new(),
            SdkError::Other { msg, .. } => msg.clone(),
        }
    }
    /// `repr(e)`: SDK exceptions are built with keyword arguments only, so `args == ()` and the repr is
    /// `ClassName()`; `TimeoutError()`; others `Class('msg')`.
    pub fn py_repr(&self) -> String {
        match self {
            SdkError::Api(a) => format!("{}()", a.class),
            SdkError::Timeout => "TimeoutError()".to_string(),
            SdkError::Other { class, msg } => {
                if msg.is_empty() {
                    format!("{class}()")
                } else {
                    format!("{class}({})", pyfmt::repr_str(msg))
                }
            }
        }
    }
    /// `f"{type(e).__name__}: {e}"`
    pub fn type_and_msg(&self) -> String {
        format!("{}: {}", self.class(), self.py_str())
    }
    /// The exception as it propagates out of the venue (set_leverage / add_isolated_margin re-raise).
    /// `Display` keeps `str(e)` (the repr of SDK exceptions would be `ClassName()`, DESIGN §13 cosmetic).
    pub fn to_venue_error(&self) -> VenueError {
        match self {
            SdkError::Api(a) => VenueError::http(&a.class, a.status, a.to_string()),
            SdkError::Timeout => VenueError::timeout(),
            SdkError::Other { class, msg } => VenueError::new(class, msg.clone()),
        }
    }
}

/// `RespSendTx` (models/resp_send_tx.py) as `from_dict` builds it: `model_construct` WITHOUT validation,
/// so every field is whatever the JSON held (`Null` when missing).
#[derive(Debug, Clone, PartialEq)]
pub struct RespSendTx {
    pub code: Value,
    pub message: Value,
    pub tx_hash: Value,
    /// the whole response object
    pub raw: Value,
}

impl RespSendTx {
    pub fn from_dict(d: &Value) -> Self {
        let g = |k: &str| d.get(k).cloned().unwrap_or(Value::Null);
        RespSendTx { code: g("code"), message: g("message"), tx_hash: g("tx_hash"), raw: d.clone() }
    }
    /// A plain `{"code": .., "message": ..}` response (tests).
    pub fn with_code(code: i64, message: Option<&str>) -> Self {
        let raw = serde_json::json!({"code": code, "message": message, "tx_hash": "0x"});
        Self::from_dict(&raw)
    }
    /// SDK decorator test `ret.code != CODE_OK` (signer_client.py:241).
    pub fn sdk_code_failed(&self) -> bool {
        !pyval::eq_int(&self.code, 200)
    }
    /// Venue test `(getattr(resp, "code", 200) or 200) != 200` (venue_lighter.py:415): a falsy code
    /// (missing / None / 0) counts as 200.
    // PY-QUIRK: venue-lighter.md §4.12 row E — code 0 / None is success for the venue, failure for the SDK.
    pub fn venue_code_failed(&self) -> bool {
        pyval::truthy(&self.code) && !pyval::eq_int(&self.code, 200)
    }
}

/// Env var naming the shared nonce file base (`<base>.<account>.<api_key>` is used).
pub const NONCE_FILE_ENV: &str = "LIGHTER_NONCE_FILE";
/// How long a send waits for the other process to finish its own send before giving up (definite
/// failure, nothing sent). Must stay below SEND_TIMEOUT_SEC (3 s): a longer wait is cut by the send
/// timeout and reported as "outcome unknown" although nothing was sent.
pub const SHARED_NONCE_WAIT_SEC: f64 = 2.0;

/// Several bot processes on ONE Lighter API key. Lighter
/// takes each key's nonces one after the other, so the processes take turns: a send holds an exclusive
/// `flock` on the file from "pick the nonce" until Lighter's answer, reads the last used nonce other
/// processes left there before picking, and writes its own last used nonce before letting go. A hard
/// refresh (server `nextNonce - 1`) is written to the file under the same lock.
#[derive(Debug, Clone)]
pub struct SharedNonce {
    pub path: std::path::PathBuf,
}

/// An open, `flock`-ed shared nonce file; closing it (drop) releases the lock.
pub struct SharedNonceGuard {
    file: std::fs::File,
}

impl SharedNonce {
    /// From `LIGHTER_NONCE_FILE` (unset or empty = not shared).
    pub fn from_env(account_index: i64, api_key_index: i64) -> Option<Self> {
        let base = std::env::var(NONCE_FILE_ENV).ok().filter(|b| !b.trim().is_empty())?;
        Some(SharedNonce::at(&base, account_index, api_key_index))
    }
    pub fn at(base: &str, account_index: i64, api_key_index: i64) -> Self {
        SharedNonce { path: std::path::PathBuf::from(format!("{}.{}.{}", base.trim(), account_index, api_key_index)) }
    }
    /// Exclusive lock, polled every 2 ms up to `wait` seconds (the event loop keeps running meanwhile).
    pub async fn lock(&self, wait: f64) -> Result<SharedNonceGuard, String> {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&self.path)
            .map_err(|e| format!("shared nonce file {}: {e}", self.path.display()))?;
        let t0 = tokio::time::Instant::now();
        loop {
            match file.try_lock() {
                Ok(()) => return Ok(SharedNonceGuard { file }),
                Err(std::fs::TryLockError::WouldBlock) => {
                    if t0.elapsed().as_secs_f64() >= wait {
                        return Err(format!("shared key lock busy for {wait:.1}s")); // no "nonce" in the text: not a rejection
                    }
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
                Err(std::fs::TryLockError::Error(e)) => return Err(format!("shared nonce file {}: {e}", self.path.display())),
            }
        }
    }
}

impl SharedNonceGuard {
    /// Last used nonce another process left (None: empty or unreadable file).
    pub fn read(&mut self) -> Option<i64> {
        use std::io::{Read, Seek, SeekFrom};
        let mut s = String::new();
        self.file.seek(SeekFrom::Start(0)).ok()?;
        self.file.read_to_string(&mut s).ok()?;
        s.trim().parse::<i64>().ok()
    }
    /// Empty the file: "last nonce unknown, ask the server".
    pub fn clear(&mut self) {
        if self.file.set_len(0).is_err() {
            log_warning!(names::LIGHTER, "[NONCE] could not clear the shared nonce file");
        }
    }
    /// Store the last used nonce (best effort; a failed write shows up as one "invalid nonce" + refresh).
    pub fn write(&mut self, v: i64) {
        use std::io::{Seek, SeekFrom, Write};
        let ok = self.file.set_len(0).is_ok()
            && self.file.seek(SeekFrom::Start(0)).is_ok()
            && self.file.write_all(format!("{v}\n").as_bytes()).is_ok()
            && self.file.flush().is_ok();
        if !ok {
            log_warning!(names::LIGHTER, "[NONCE] could not write the shared nonce file");
        }
    }
}

/// Python `(created_tx, resp, err)` triple of the SDK signing+send calls.
pub type TxTriple = (Option<SignedTx>, Option<RespSendTx>, Option<String>);

/// `OptimisticNonceManager` (sdk nonce_manager.py:25-125) with ONE api key: lazy fetch (`server - 1`),
/// `+1` per tx under the per-key lock held through the HTTP response, `acknowledge_failure` = `-1`,
/// `hard_refresh` = `server - 1` (does NOT take the key lock, Q3).
#[derive(Debug)]
pub struct NonceManager {
    pub account_index: i64,
    pub api_key_index: i64,
    nonce: RefCell<HashMap<i64, i64>>,
    pub key_lock: Rc<AsyncLock>,
    /// Cross-process sharing of this key's nonce (None = this process owns the key alone).
    pub shared: Option<SharedNonce>,
}

impl NonceManager {
    pub fn new(account_index: i64, api_key_index: i64) -> Self {
        NonceManager { account_index, api_key_index, nonce: RefCell::new(HashMap::new()), key_lock: AsyncLock::new(), shared: None }
    }
    /// Same, sharing the nonce with other processes through `shared`.
    pub fn with_shared(account_index: i64, api_key_index: i64, shared: Option<SharedNonce>) -> Self {
        NonceManager { shared, ..NonceManager::new(account_index, api_key_index) }
    }
    /// `nonce[key] -= 1` if cached (never raises).
    pub fn acknowledge_failure(&self, api_key_index: i64) {
        if let Some(n) = self.nonce.borrow_mut().get_mut(&api_key_index) {
            *n -= 1;
        }
    }
    /// Cached last-used nonce (`nonce.get(key)`).
    pub fn get(&self, api_key_index: i64) -> Option<i64> {
        self.nonce.borrow().get(&api_key_index).copied()
    }
    /// `nonce[key] = value`.
    pub fn set(&self, api_key_index: i64, value: i64) {
        self.nonce.borrow_mut().insert(api_key_index, value);
    }
    /// Drop the cached nonce: the next send fetches the server's.
    pub fn forget(&self, api_key_index: i64) {
        self.nonce.borrow_mut().remove(&api_key_index);
    }
    /// `rotate_key()`: one key -> always ours.
    pub fn rotate_key(&self) -> i64 {
        self.api_key_index
    }
    /// The `+1` of `async_next_nonce` once the key is cached.
    fn incr(&self, api_key_index: i64) -> i64 {
        let mut m = self.nonce.borrow_mut();
        let n = m.entry(api_key_index).or_insert(-1);
        *n += 1;
        *n
    }
}

/// `process_api_key_and_nonce` managed branch (sdk signer_client.py:229-252): take the key lock, lazy
/// fetch (`fetch()` = server next nonce), `+1`, run `f(nonce, key)` under the lock; `-1` on a definite
/// failure (`(ret is None and err) or (ret and ret.code != 200)`); a `BadRequestException` is turned into
/// `(None, None, trim_exc(str(e)))` after a hard refresh ("invalid nonce") or a `-1`; every other error
/// propagates WITHOUT touching the nonce.
pub async fn with_managed_nonce<N, NFut, F, Fut>(nm: &NonceManager, fetch: N, f: F) -> Result<TxTriple, SdkError>
where
    N: Fn() -> NFut,
    NFut: Future<Output = Result<i64, SdkError>>,
    F: FnOnce(i64, i64) -> Fut,
    Fut: Future<Output = Result<TxTriple, SdkError>>,
{
    let key = nm.rotate_key();
    let lock = Rc::clone(&nm.key_lock);
    let _guard = lock.acquire().await;
    // shared key: wait for the other process's send to finish, then continue from its last nonce
    let mut file = match &nm.shared {
        None => None,
        Some(sh) => match sh.lock(SHARED_NONCE_WAIT_SEC).await {
            // nothing signed or sent, nonce untouched: a definite failure (send-failed, never "unknown")
            Err(e) => return Ok((None, None, Some(e))),
            Ok(mut g) => {
                // the file is the truth for a shared key. Empty = the last sender's outcome is unknown
                // (transport error, timeout, a dropped send): forget the cached value and ask the server
                match g.read() {
                    Some(v) => nm.set(key, v),
                    None => nm.forget(key),
                }
                // left empty while the send is in flight, so a send that never comes back (timeout drops
                // this future) cannot leave a stale nonce behind for the next process
                g.clear();
                Some(g)
            }
        },
    };
    let r = managed_nonce_body(nm, key, fetch, f).await;
    if let Some(g) = file.as_mut() {
        // an Err is "outcome unknown" (the caller may roll the cache back afterwards, outside this lock):
        // leave the file empty and the next send of any process starts from the server's nonce
        if r.is_ok() {
            if let Some(v) = nm.get(key) {
                g.write(v);
            }
        } else {
            nm.forget(key);
        }
    }
    r
}

async fn managed_nonce_body<N, NFut, F, Fut>(nm: &NonceManager, key: i64, fetch: N, f: F) -> Result<TxTriple, SdkError>
where
    N: Fn() -> NFut,
    NFut: Future<Output = Result<i64, SdkError>>,
    F: FnOnce(i64, i64) -> Fut,
    Fut: Future<Output = Result<TxTriple, SdkError>>,
{
    // async_next_nonce: `_ensure_nonce` (lazy fetch, server - 1) then `+= 1`
    if nm.get(key).is_none() {
        let server = fetch().await?;
        nm.set(key, server - 1);
    }
    let nonce = nm.incr(key);
    match f(nonce, key).await {
        Ok(t) => {
            let failed = match &t.1 {
                None => t.2.as_deref().is_some_and(|e| !e.is_empty()),
                Some(r) => r.sdk_code_failed(),
            };
            if failed {
                nm.acknowledge_failure(key);
            }
            Ok(t)
        }
        Err(SdkError::Api(a)) if a.class == "BadRequestException" => {
            let s = a.to_string();
            if s.contains("invalid nonce") {
                let server = fetch().await?;
                nm.set(key, server - 1);
            } else {
                nm.acknowledge_failure(key);
            }
            Ok((None, None, Some(trim_exc(&s))))
        }
        Err(e) => Err(e),
    }
}

/// SDK `update_margin`: `int(usdc_amount * USDC_TICKER_SCALE)` with `USDC_TICKER_SCALE = 1e6`.
// PY-QUIRK: venue-lighter.md Q9 — truncates toward zero (1.005 -> 1004999).
pub fn usdc_amount_units(usd: f64) -> i64 {
    (usd * 1e6) as i64
}

/// sdk `trim_exc(s) = s.strip().split("\n")[-1]`.
pub fn trim_exc(s: &str) -> String {
    s.trim().rsplit('\n').next().unwrap_or("").to_string()
}

/// Everything the venue asks of the SDK `SignerClient` (production: [`SignerClient`]; tests: fakes).
#[async_trait(?Send)]
pub trait LighterSdk {
    /// `create_order(...)` through the nonce decorator (`nonce=-1, api_key_index=255` = managed).
    async fn create_order(&self, args: CreateOrderArgs) -> Result<TxTriple, SdkError>;
    /// `update_leverage(market, margin_mode, leverage)`.
    async fn update_leverage(&self, market_index: i32, margin_mode: i32, leverage: u32) -> Result<TxTriple, SdkError>;
    /// `update_margin(market, usd, direction)`.
    async fn update_margin(&self, market_index: i32, usdc_amount: f64, direction: i32) -> Result<TxTriple, SdkError>;
    /// `nonce_manager.acknowledge_failure(key)` (never raises).
    fn acknowledge_failure(&self, api_key_index: i64);
    /// `nonce_manager.async_hard_refresh_nonce(key)`.
    async fn hard_refresh_nonce(&self, api_key_index: i64) -> Result<(), SdkError>;
    /// `RootApi(api_client).status()` on the order-path HTTP session.
    async fn root_status(&self) -> Result<(), SdkError>;
    /// `create_auth_token_with_expiry(api_key_index=key)`; `Err` = the SDK's `error` (not None).
    fn create_auth_token(&self, api_key_index: i64) -> Result<String, String>;
    /// `api_client.close()`.
    async fn close(&self);
}

/// SDK `SignerClient` subset (signer_client.py:341-1401) on top of [`GoSigner`]. Its HTTP session is
/// separate from the engine's (same `HttpClient` type, its own instance; `trust_env` proxies honoured).
pub struct SignerClient {
    pub url: String,
    pub chain_id: i64,
    pub account_index: i64,
    pub api_key_index: i64,
    pub go: GoSigner,
    pub http: HttpClient,
    pub nonce_manager: NonceManager,
    closed: Cell<bool>,
}

/// Response model a call deserializes on 200 (400 always maps to `ResultCode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SdkModel {
    RespSendTx,
    NextNonce,
    ZkLighterInfo,
}

impl SdkModel {
    fn name(self) -> &'static str {
        match self {
            SdkModel::RespSendTx => "RespSendTx",
            SdkModel::NextNonce => "NextNonce",
            SdkModel::ZkLighterInfo => "ZkLighterInfo",
        }
    }
}

/// `str(ResultCode)` as pydantic renders a `model_construct`ed model:
/// `code=<repr> message=<repr> additional_properties={<extra keys>}`.
pub fn result_code_str(d: &serde_json::Map<String, Value>) -> String {
    let rep = |k: &str| d.get(k).map_or_else(|| "None".to_string(), pyval::py_repr);
    let extra: Vec<String> = d
        .iter()
        .filter(|(k, _)| k.as_str() != "code" && k.as_str() != "message")
        .map(|(k, v)| format!("{}: {}", pyfmt::repr_str(k), pyval::py_repr(v)))
        .collect();
    format!("code={} message={} additional_properties={{{}}}", rep("code"), rep("message"), extra.join(", "))
}

/// The SDK's `ApiClient.response_deserialize` + `deserialize` (api_client.py:290-334, 388-418) for one
/// response: returns the `from_dict` object (`Some(dict)`, `None` for a JSON null / untyped 2xx) or the
/// exception Python raises. `headers_repr` is the rendered header proxy (`None` when no headers).
pub fn sdk_classify(status: u16, reason: &str, headers_repr: Option<String>, content_type: Option<&str>, body: &[u8], model: SdkModel) -> Result<Option<Value>, SdkError> {
    let typed = status == 200 || status == 400;
    let ok = (200..=299).contains(&status);
    let mut response_text: Option<String> = None;
    let mut data: Option<Value> = None;
    let mut raised: Option<SdkError> = None;
    if typed {
        match std::str::from_utf8(body) {
            Err(e) => raised = Some(SdkError::other("UnicodeDecodeError", e.to_string())),
            Ok(text) => {
                response_text = Some(text.to_string());
                let parsed: Result<Value, SdkError> = match content_type {
                    None => Ok(serde_json::from_str::<Value>(text).unwrap_or_else(|_| Value::String(text.to_string()))),
                    Some(ct) if ct.starts_with("application/json") => {
                        if text.is_empty() {
                            Ok(Value::String(String::new()))
                        } else {
                            serde_json::from_str::<Value>(text).map_err(|e| SdkError::other("JSONDecodeError", e.to_string()))
                        }
                    }
                    Some(ct) if ct.starts_with("text/plain") => Ok(Value::String(text.to_string())),
                    Some(ct) => Err(SdkError::Api(ApiException {
                        class: "ApiException".to_string(),
                        status: 0,
                        reason: format!("Unsupported content type: {ct}"),
                        body: String::new(),
                        headers: None,
                    })),
                };
                match parsed {
                    Err(e) => raised = Some(e),
                    Ok(Value::Null) => {}
                    Ok(v @ Value::Object(_)) => data = Some(v),
                    Ok(other) => {
                        let m = if status == 400 { "ResultCode" } else { model.name() };
                        raised = Some(SdkError::other(
                            "ValidationError",
                            format!("1 validation error for {m}\n  Input should be a valid dictionary or instance of {m} [type=model_type, input_value={}, input_type={}]", pyval::py_repr(&other), pyval::type_name(&other)),
                        ));
                    }
                }
            }
        }
    }
    if !ok {
        // `finally: raise ApiException.from_response(http_resp, body=response_text, data=return_data)`
        let body_text = match (&data, &response_text) {
            (Some(Value::Object(m)), _) => result_code_str(m),
            (_, Some(t)) => t.clone(),
            (_, None) => String::from_utf8(body.to_vec()).unwrap_or_default(),
        };
        return Err(SdkError::Api(ApiException {
            class: ApiException::class_for_status(status).to_string(),
            status,
            reason: reason.to_string(),
            body: body_text,
            headers: headers_repr,
        }));
    }
    if let Some(e) = raised {
        return Err(e);
    }
    Ok(data)
}

/// aiohttp `CIMultiDictProxy` repr of response headers (`None` when there are none).
fn headers_repr(h: &reqwest::header::HeaderMap) -> Option<String> {
    if h.is_empty() {
        return None;
    }
    let items: Vec<String> = h
        .iter()
        .map(|(k, v)| format!("{}: {}", pyfmt::repr_str(k.as_str()), pyfmt::repr_str(&String::from_utf8_lossy(v.as_bytes()))))
        .collect();
    Some(format!("<CIMultiDictProxy({})>", items.join(", ")))
}

/// Map a transport error of the SDK session to the aiohttp exception class Python would see.
fn sdk_transport_error(e: &reqwest::Error) -> SdkError {
    if e.is_timeout() {
        SdkError::other("TimeoutError", "")
    } else if e.is_connect() {
        SdkError::other("ClientConnectorError", e.to_string())
    } else {
        SdkError::other("ClientOSError", e.to_string())
    }
}

impl SignerClient {
    /// `SignerClient(url, account_index, {api_key_index: key}, chain_id)` + strip `0x` + FFI CreateClient.
    pub fn new(url: &str, account_index: i64, api_key_index: i64, private_key: &str, chain_id: i64, lib: &std::path::Path) -> Result<Self, VenueError> {
        // validate_api_private_keys: strip a leading "0x"
        let key = private_key.strip_prefix("0x").unwrap_or(private_key);
        // get_signer(): ctypes.CDLL failure is an OSError in Python
        let go = GoSigner::load(lib).map_err(|e| VenueError::new("OSError", e))?;
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(reqwest::header::USER_AGENT, reqwest::header::HeaderValue::from_static(SDK_USER_AGENT));
        headers.insert(reqwest::header::ACCEPT, reqwest::header::HeaderValue::from_static("application/json"));
        let http = reqwest::Client::builder()
            .pool_idle_timeout(Duration::from_secs_f64(SDK_KEEPALIVE_SEC))
            .default_headers(headers)
            .build()
            .map_err(|e| VenueError::new("ClientError", e.to_string()))?;
        let shared = SharedNonce::from_env(account_index, api_key_index);
        if let Some(sh) = &shared {
            log_info!(names::LIGHTER, "[NONCE] api key %d shared with other processes through %s", api_key_index, sh.path.display().to_string().as_str());
        }
        let nonce_manager = NonceManager::with_shared(account_index, api_key_index, shared);
        // CL-4: a CreateClient error is a plain `Exception(err)` (not RuntimeError)
        go.create_client(url, key, chain_id as i32, api_key_index as i32, account_index).map_err(|e| VenueError::new("Exception", e))?;
        Ok(SignerClient { url: url.to_string(), chain_id, account_index, api_key_index, go, http, nonce_manager, closed: Cell::new(false) })
    }
    /// FFI `CheckClient` (blocking; error text ends with ` on api key {idx}`).
    pub fn check_client(&self) -> Option<String> {
        match self.go.check_client(self.api_key_index as i32, self.account_index) {
            Ok(()) => None,
            Err(e) => Some(format!("{e} on api key {}", self.api_key_index)),
        }
    }
    /// `create_auth_token_with_expiry(deadline=-1, api_key_index=<ours>)`: `int(time.time()) + 600`.
    pub fn create_auth_token_with_expiry(&self) -> Result<String, String> {
        self.auth_token_for(self.api_key_index)
    }
    fn auth_token_for(&self, api_key_index: i64) -> Result<String, String> {
        let deadline = 10 * 60 + clock::now().floor() as i64;
        self.go.create_auth_token(deadline, api_key_index as i32, self.account_index)
    }
    /// One request on the SDK session (300 s total timeout) + response classification.
    async fn call(&self, rb: reqwest::RequestBuilder, model: SdkModel) -> Result<Option<Value>, SdkError> {
        if self.closed.get() {
            return Err(SdkError::other("RuntimeError", "Session is closed"));
        }
        let resp = rb.timeout(Duration::from_secs_f64(SDK_HTTP_TIMEOUT_SEC)).send().await.map_err(|e| sdk_transport_error(&e))?;
        let status = resp.status();
        let reason = status.canonical_reason().unwrap_or("").to_string();
        let hrepr = headers_repr(resp.headers());
        let ct = resp.headers().get(reqwest::header::CONTENT_TYPE).map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned());
        let body = resp.bytes().await.map_err(|e| sdk_transport_error(&e))?;
        sdk_classify(status.as_u16(), &reason, hrepr, ct.as_deref(), &body, model)
    }
    /// `GET /api/v1/nextNonce?account_index=&api_key_index=` -> nonce.
    pub async fn next_nonce(&self) -> Result<i64, SdkError> {
        let rb = self
            .http
            .get(format!("{}/api/v1/nextNonce", self.url))
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .query(&[("account_index", self.account_index.to_string()), ("api_key_index", self.api_key_index.to_string())]);
        let d = self.call(rb, SdkModel::NextNonce).await?;
        let d = d.ok_or_else(|| SdkError::other("AttributeError", "'NoneType' object has no attribute 'nonce'"))?;
        // model_construct: no validation; `resp.nonce - 1` needs an int
        match d.get("nonce") {
            Some(Value::Number(n)) if n.is_i64() => Ok(n.as_i64().unwrap_or(0)),
            Some(other) => Err(SdkError::other("TypeError", format!("unsupported operand type(s) for -: '{}' and 'int'", pyval::type_name(other)))),
            None => Err(SdkError::other("TypeError", "unsupported operand type(s) for -: 'NoneType' and 'int'")),
        }
    }
    /// `async_hard_refresh_nonce(key)`: `nonce[key] = server - 1` (no key lock).
    // PY-QUIRK: venue-lighter.md Q3 — the hard refresh does not take the SDK per-key lock.
    pub async fn hard_refresh_nonce(&self) -> Result<(), SdkError> {
        // shared key: refresh while no other process is mid-send, and leave the result for it
        let mut file = match &self.nonce_manager.shared {
            None => None,
            Some(sh) => Some(sh.lock(SHARED_NONCE_WAIT_SEC).await.map_err(|e| SdkError::other("OSError", e))?),
        };
        let n = self.next_nonce().await?;
        self.nonce_manager.set(self.api_key_index, n - 1);
        if let Some(g) = file.as_mut() {
            g.write(n - 1);
        }
        Ok(())
    }
    /// `POST /api/v1/sendTx` form `tx_type=<int>&tx_info=<json>`; `tx_info[0] != '{'` -> `Exception(tx_info)`.
    /// `Ok(None)` when the 200 body is JSON `null` (the SDK then returns `None`).
    pub async fn send_tx(&self, tx_type: u8, tx_info: &str) -> Result<Option<RespSendTx>, SdkError> {
        match tx_info.chars().next() {
            None => return Err(SdkError::other("IndexError", "string index out of range")),
            Some('{') => {}
            Some(_) => return Err(SdkError::other("Exception", tx_info)),
        }
        let rb = self
            .http
            .post(format!("{}/api/v1/sendTx", self.url))
            .form(&[("tx_type", tx_type.to_string()), ("tx_info", tx_info.to_string())]);
        let d = self.call(rb, SdkModel::RespSendTx).await?;
        Ok(d.as_ref().map(RespSendTx::from_dict))
    }
    /// Sign + send one CreateOrder with explicit nonce/key (the decorated function body).
    async fn create_order_inner(&self, args: CreateOrderArgs) -> Result<TxTriple, SdkError> {
        match self.go.sign_create_order(&args) {
            Err(e) => Ok((None, None, Some(e))),
            Ok(tx) => {
                let resp = self.send_tx(tx.tx_type, &tx.tx_info).await?;
                Ok((Some(tx), resp, None))
            }
        }
    }
    /// `create_order(...)` through the nonce decorator (§7.2): BadRequest(400) handled inside
    /// (`invalid nonce` -> hard refresh, else -1) and returned as `(None, None, trim_exc(str(e)))`;
    /// every other exception propagates WITHOUT touching the nonce.
    pub async fn create_order(&self, args: CreateOrderArgs) -> Result<TxTriple, SdkError> {
        let mut args = args;
        args.account_index = self.account_index;
        if !(args.api_key_index == consts::DEFAULT_API_KEY_INDEX && args.nonce == -1) {
            // caller-managed nonce: the nonce manager is not involved
            return match self.create_order_inner(args).await {
                Err(SdkError::Api(a)) if a.class == "BadRequestException" => Ok((None, None, Some(trim_exc(&a.to_string())))),
                r => r,
            };
        }
        with_managed_nonce(&self.nonce_manager, || self.next_nonce(), |nonce, key| {
            args.nonce = nonce;
            args.api_key_index = key as i32;
            self.create_order_inner(args)
        })
        .await
    }
    /// `update_leverage(market, ISOLATED, lev)`: `imf = int(10_000 / lev)`.
    pub async fn update_leverage(&self, market_index: i32, margin_mode: i32, leverage: u32) -> Result<TxTriple, SdkError> {
        with_managed_nonce(&self.nonce_manager, || self.next_nonce(), |nonce, key| async move {
            if leverage == 0 {
                return Err(SdkError::other("ZeroDivisionError", "division by zero"));
            }
            let imf = (10_000.0 / leverage as f64) as i32;
            match self.go.sign_update_leverage(market_index, imf, margin_mode, nonce, key as i32, self.account_index) {
                Err(e) => Ok((None, None, Some(e))),
                Ok(tx) => {
                    let resp = self.send_tx(tx.tx_type, &tx.tx_info).await?;
                    Ok((Some(tx), resp, None))
                }
            }
        })
        .await
    }
    /// `update_margin(market, usd, ADD)`: `int(usd * 1e6)` TRUNCATES (Q9).
    pub async fn update_margin(&self, market_index: i32, usdc_amount: f64, direction: i32) -> Result<TxTriple, SdkError> {
        with_managed_nonce(&self.nonce_manager, || self.next_nonce(), |nonce, key| async move {
            let amount = usdc_amount_units(usdc_amount);
            match self.go.sign_update_margin(market_index, amount, direction, nonce, key as i32, self.account_index) {
                Err(e) => Ok((None, None, Some(e))),
                Ok(tx) => {
                    let resp = self.send_tx(tx.tx_type, &tx.tx_info).await?;
                    Ok((Some(tx), resp, None))
                }
            }
        })
        .await
    }
    /// `RootApi(api_client).status()` = `GET {url}/` on the SDK session (keep-warm).
    pub async fn root_status(&self) -> Result<(), SdkError> {
        let rb = self.http.get(format!("{}/", self.url)).header(reqwest::header::CONTENT_TYPE, "application/json");
        self.call(rb, SdkModel::ZkLighterInfo).await.map(|_| ())
    }
    /// `signer.api_client.close()` (later calls fail like a closed aiohttp session).
    pub async fn close(&self) {
        self.closed.set(true);
    }
}

#[async_trait(?Send)]
impl LighterSdk for SignerClient {
    async fn create_order(&self, args: CreateOrderArgs) -> Result<TxTriple, SdkError> {
        SignerClient::create_order(self, args).await
    }
    async fn update_leverage(&self, market_index: i32, margin_mode: i32, leverage: u32) -> Result<TxTriple, SdkError> {
        SignerClient::update_leverage(self, market_index, margin_mode, leverage).await
    }
    async fn update_margin(&self, market_index: i32, usdc_amount: f64, direction: i32) -> Result<TxTriple, SdkError> {
        SignerClient::update_margin(self, market_index, usdc_amount, direction).await
    }
    fn acknowledge_failure(&self, api_key_index: i64) {
        self.nonce_manager.acknowledge_failure(api_key_index);
    }
    async fn hard_refresh_nonce(&self, api_key_index: i64) -> Result<(), SdkError> {
        let n = self.next_nonce().await?;
        self.nonce_manager.set(api_key_index, n - 1);
        Ok(())
    }
    async fn root_status(&self) -> Result<(), SdkError> {
        SignerClient::root_status(self).await
    }
    fn create_auth_token(&self, api_key_index: i64) -> Result<String, String> {
        self.auth_token_for(api_key_index)
    }
    async fn close(&self) {
        SignerClient::close(self).await
    }
}

// =============================================================================================
// The venue's own public REST reads (`_get`, engine session)
// =============================================================================================

/// `_get(url, params)`: GET, 10 s total, `raise_for_status`, aiohttp `r.json()`.
#[async_trait(?Send)]
pub trait RestGet {
    async fn get(&self, url: &str, params: &[(&str, String)]) -> Result<Value, VenueError>;
}

/// Production [`RestGet`] on the engine's shared HTTP client.
pub struct ReqwestRest {
    pub http: HttpClient,
}

/// aiohttp `json_re = ^application/(?:[\w.+-]+?\+)?json` (match at the start only).
pub fn aiohttp_json_ctype(ct: &str) -> bool {
    let Some(rest) = ct.strip_prefix("application/") else {
        return false;
    };
    if rest.starts_with("json") {
        return true;
    }
    let word = |c: char| c.is_alphanumeric() || c == '_' || c == '.' || c == '+' || c == '-';
    for (i, c) in rest.char_indices() {
        if c == '+' && i > 0 && rest[..i].chars().all(word) && rest[i + 1..].starts_with("json") {
            return true;
        }
        if !word(c) {
            break;
        }
    }
    false
}

fn rest_transport_error(e: &reqwest::Error) -> VenueError {
    if e.is_timeout() {
        VenueError::timeout()
    } else if e.is_connect() {
        VenueError::new("ClientConnectorError", e.to_string())
    } else {
        VenueError::new("ClientOSError", e.to_string())
    }
}

#[async_trait(?Send)]
impl RestGet for ReqwestRest {
    async fn get(&self, url: &str, params: &[(&str, String)]) -> Result<Value, VenueError> {
        let mut rb = self.http.get(url).timeout(Duration::from_secs_f64(REST_TIMEOUT_SEC));
        if !params.is_empty() {
            rb = rb.query(params);
        }
        let resp = rb.send().await.map_err(|e| rest_transport_error(&e))?;
        let status = resp.status();
        let real_url = resp.url().to_string();
        let reason = status.canonical_reason().unwrap_or("").to_string();
        if status.as_u16() >= 400 {
            return Err(VenueError::http(
                "ClientResponseError",
                status.as_u16(),
                format!("{}, message={}, url={}", status.as_u16(), pyfmt::repr_str(&reason), pyfmt::repr_str(&real_url)),
            ));
        }
        let ct = resp.headers().get(reqwest::header::CONTENT_TYPE).map(|v| String::from_utf8_lossy(v.as_bytes()).to_lowercase()).unwrap_or_default();
        let body = resp.bytes().await.map_err(|e| rest_transport_error(&e))?;
        if !aiohttp_json_ctype(&ct) {
            return Err(VenueError::http(
                "ContentTypeError",
                status.as_u16(),
                format!(
                    "{}, message={}, url={}",
                    status.as_u16(),
                    pyfmt::repr_str(&format!("Attempt to decode JSON with unexpected mimetype: {ct}")),
                    pyfmt::repr_str(&real_url)
                ),
            ));
        }
        let text = String::from_utf8_lossy(&body);
        let stripped = text.trim();
        if stripped.is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_str::<Value>(stripped).map_err(|e| VenueError::new("JSONDecodeError", e.to_string()))
    }
}

// =============================================================================================
// The venue
// =============================================================================================

/// The hedge venue. Engine-owned fields live in `engine::VenueState`.
pub struct LighterVenue {
    id: VenueId,
    conf: VenueConf,
    profile: LighterProfile,
    http: HttpClient,
    settle_timeout: f64,
    opts: LighterOptions,
    pub timing: LighterTiming,
    book: SharedBook,
    market: RefCell<Option<LighterMarket>>,
    signer: RefCell<Option<Rc<dyn LighterSdk>>>,
    rest: RefCell<Rc<dyn RestGet>>,
    /// `orders_feed` (set by `start_tasks(live=True)`)
    orders_feed: RefCell<Option<Rc<AccountOrdersShared>>>,
    /// `start_tasks(live=False)` was called (SHADOW / record-only: public book only).
    public_only: Cell<bool>,
    /// websocket connector used by `start_tasks` (tests inject a fake).
    connector: RefCell<SharedConnector>,
    /// `_coi = int(time.time()*1000)` at construction; pre-increment
    coi: Cell<i64>,
}

impl LighterVenue {
    /// venue_lighter.py:173-203 (asserts a lighter profile). No I/O.
    pub fn new(id: VenueId, conf: VenueConf, http: HttpClient, settle_timeout_sec: f64, opts: LighterOptions) -> Self {
        // `assert conf.lighter_profile is not None`: config always sets it for kind "lighter"; a missing
        // profile leaves empty URLs so load_market fails at startup instead of panicking here.
        let profile = conf
            .lighter_profile
            .clone()
            .unwrap_or(LighterProfile { name: String::new(), api_url: String::new(), ws_url: String::new(), chain_id: 0 });
        let rest: Rc<dyn RestGet> = Rc::new(ReqwestRest { http: http.clone() });
        LighterVenue {
            id,
            conf,
            profile,
            http,
            settle_timeout: settle_timeout_sec,
            opts,
            timing: LighterTiming::default(),
            book: crate::book::OrderBook::shared(),
            market: RefCell::new(None),
            signer: RefCell::new(None),
            rest: RefCell::new(rest),
            orders_feed: RefCell::new(None),
            public_only: Cell::new(false),
            connector: RefCell::new(default_connector()),
            coi: Cell::new((clock::now() * 1000.0) as i64),
        }
    }
    /// `_get(path, params)` (venue_lighter.py:207-212): engine session, 10 s, raise_for_status, JSON.
    pub async fn get(&self, path: &str, params: &[(&str, String)]) -> Result<serde_json::Value, VenueError> {
        let rest = Rc::clone(&self.rest.borrow());
        let url = format!("{}{}", self.profile.api_url, path);
        rest.get(&url, params).await
    }
    /// Loaded market (None before `load_market`).
    pub fn market(&self) -> Option<LighterMarket> {
        self.market.borrow().clone()
    }
    /// `market_id` (-1 before `load_market`).
    pub fn market_id(&self) -> i64 {
        self.market.borrow().as_ref().map_or(-1, |m| m.market_id)
    }
    /// `price_decimals` (2 before `load_market`).
    pub fn price_decimals(&self) -> u32 {
        self.market.borrow().as_ref().map_or(2, |m| m.price_decimals)
    }
    /// `(mmf, liq_fee)` (0.0 before `load_market`).
    pub fn margin_fractions(&self) -> (f64, f64) {
        self.market.borrow().as_ref().map_or((0.0, 0.0), |m| (m.mmf, m.liq_fee))
    }
    /// Test hook (Python tests set `v.market_id`, `v.size_decimals`, ... directly).
    pub fn set_market(&self, m: LighterMarket) {
        *self.market.borrow_mut() = Some(m);
    }
    /// Test hook (Python tests assign `v.signer`). Production: `init_signer`.
    pub fn set_sdk(&self, sdk: Rc<dyn LighterSdk>) {
        *self.signer.borrow_mut() = Some(sdk);
    }
    /// Test hook (Python tests replace `v._get`).
    pub fn set_rest(&self, rest: Rc<dyn RestGet>) {
        *self.rest.borrow_mut() = rest;
    }
    /// Test hook (Python tests assign `v.orders_feed`). Production: `start_tasks(live=True)`.
    pub fn install_orders_feed(&self, feed: Option<Rc<AccountOrdersShared>>) {
        *self.orders_feed.borrow_mut() = feed;
    }
    /// Test hook: websocket connector for the feeds `start_tasks` spawns.
    pub fn set_connector(&self, c: SharedConnector) {
        *self.connector.borrow_mut() = c;
    }
    /// Test hook (Python tests assign `v._coi`).
    pub fn set_coi(&self, c: i64) {
        self.coi.set(c);
    }
    /// The installed SDK (None before `init_signer`).
    pub fn sdk(&self) -> Option<Rc<dyn LighterSdk>> {
        self.signer.borrow().clone()
    }
    fn api_key_index(&self) -> Option<i64> {
        self.conf.lighter_creds.as_ref().and_then(|c| c.api_key_index)
    }
    /// `_account()` (venue_lighter.py:485-494): `GET /api/v1/account?by=index&value=<idx>` -> first
    /// account or None (also None when creds/account_index are missing). SHADOW: the index comes from
    /// `--lighter-account-index` via `config::inject_read_identity`.
    pub async fn account(&self) -> Result<Option<serde_json::Value>, VenueError> {
        let Some(idx) = self.conf.lighter_creds.as_ref().and_then(|c| c.account_index) else {
            return Ok(None);
        };
        let data = self.get("/api/v1/account", &[("by", "index".to_string()), ("value", idx.to_string())]).await?;
        let accts = pyval::get(&data, "accounts")?;
        Ok(match accts {
            // `for acct in ...: return acct` returns the first row as is, so a JSON `null` first row IS
            // Python's `None` ("account not found" / None) — review E: r_e_null_account_row_is_none.
            Some(v) => match pyval::iter_items(v)?.into_iter().next() {
                None | Some(Value::Null) => None,
                Some(x) => Some(x.clone()),
            },
            None => None,
        })
    }
    /// `_next_coi()`.
    pub fn next_coi(&self) -> i64 {
        let c = self.coi.get() + 1;
        self.coi.set(c);
        c
    }
    /// `_send_taker_coi(coi, ...)` decision table A-F (venue-lighter.md §4.12).
    pub async fn send_taker_coi(&self, coi: i64, is_buy: bool, qty: f64, limit_px: f64, reduce_only: bool) -> Result<SendResult, VenueError> {
        let Some(sdk) = self.sdk() else {
            return Err(VenueError::new("AssertionError", ""));
        };
        let feed = self.orders_feed();
        // Step 1: register the waiter BEFORE signing (sets last_activity)
        let mut watch = feed.as_ref().map(|f| f.watch(coi));
        // Step 2: integer scaling, Python round() = ties-to-even
        let (market_id, sz_dec, px_dec) = (self.market_id(), self.size_decimals(), self.price_decimals());
        // `int(round(x))` raises ValueError (NaN) / OverflowError (inf) AFTER `watch(coi)`: nothing is signed,
        // the exception propagates and the waiter stays in `_pending` (review E: r_e_nonfinite_*).
        let base_amount = py_round_int_checked(qty * pyfmt::pow10(sz_dec as i32))?;
        // PY-QUIRK: venue-lighter.md §8.3 — ctypes c_int silently wraps an out-of-range price (never for the default setup).
        let price = py_round_int_checked(limit_px * pyfmt::pow10(px_dec as i32))? as i32;
        let args = CreateOrderArgs {
            market_index: market_id as i32,
            client_order_index: coi,
            base_amount,
            price,
            is_ask: !is_buy,
            order_type: consts::ORDER_TYPE_MARKET,
            time_in_force: consts::ORDER_TIME_IN_FORCE_IMMEDIATE_OR_CANCEL,
            reduce_only,
            trigger_price: consts::NIL_TRIGGER_PRICE,
            order_expiry: consts::DEFAULT_IOC_EXPIRY,
            nonce: -1,
            api_key_index: consts::DEFAULT_API_KEY_INDEX,
            account_index: self.conf.lighter_creds.as_ref().and_then(|c| c.account_index).unwrap_or(0),
        };
        // Step 3: sign + send, bounded by SEND_TIMEOUT (dropping the future = cancellation)
        let sent = match tokio::time::timeout(secs(self.timing.send_timeout), sdk.create_order(args)).await {
            Ok(r) => r,
            Err(_) => Err(SdkError::Timeout),
        };
        let name = self.conf.label.as_str();
        match sent {
            Err(e) => {
                let status = e.status();
                let msg = e.type_and_msg();
                let s = e.py_str();
                // row A
                if matches!(status, Some(429) | Some(405)) || s.contains("(429)") || s.contains("(405)") {
                    if let Some(f) = &feed {
                        f.unwatch(coi);
                    }
                    self.rollback_nonce().await;
                    return Ok(failed(format!("RATE_LIMITED: {msg}")));
                }
                // row B
                if let Some(st) = status {
                    if (400..500).contains(&st) {
                        if let Some(f) = &feed {
                            f.unwatch(coi);
                        }
                        self.rollback_nonce().await;
                        return Ok(failed(msg));
                    }
                }
                // row C: wait for the stream FIRST, then resync
                log_warning!(names::LIGHTER, "[%s] send outcome unknown (%s) — waiting on account stream", name, msg.as_str());
                let mut info = None;
                if let (Some(f), Some(w)) = (&feed, watch.take()) {
                    info = self.wait_settle(f, coi, w).await;
                }
                self.resync_nonce().await;
                Ok(match info {
                    Some(i) => resolved(i),
                    None => SendResult { status: "unknown".to_string(), filled_base: 0.0, avg_px: None, err: None, unresolved: true, coi: None },
                })
            }
            Ok((_tx, resp, err)) => {
                // row E (tested before D)
                if err.is_some() || resp.as_ref().is_some_and(|r| r.venue_code_failed()) {
                    if let Some(f) = &feed {
                        f.unwatch(coi);
                    }
                    let mut msg = match (&err, &resp) {
                        (Some(e), _) => e.clone(),
                        (None, Some(r)) => format!("tx rejected code={} msg={}", pyval::py_str(&r.code), pyval::py_str(&r.message)),
                        (None, None) => "tx rejected code=None msg=None".to_string(),
                    };
                    let low = msg.to_lowercase();
                    // PY-QUIRK: venue-lighter.md Q1 — bare "429"/"405" substrings anywhere mark RATE_LIMITED.
                    if low.contains("rate limit") || low.contains("429") || low.contains("405") {
                        msg = format!("RATE_LIMITED: {msg}");
                    }
                    if low.contains("nonce") {
                        // PY-QUIRK: venue-lighter.md Q2 — second repair after the SDK's own.
                        self.resync_nonce().await;
                    }
                    return Ok(failed(msg));
                }
                // row D
                let (Some(f), Some(w)) = (feed, watch.take()) else {
                    return Ok(SendResult { status: "sent-unconfirmed".to_string(), filled_base: 0.0, avg_px: None, err: None, unresolved: true, coi: None });
                };
                // row F
                match self.wait_settle(&f, coi, w).await {
                    Some(i) => Ok(resolved(i)),
                    None => {
                        log_warning!(names::LIGHTER, "[%s] no settle confirmation for coi %d in %.1fs", name, coi, self.settle_timeout);
                        Ok(SendResult { status: "timeout".to_string(), filled_base: 0.0, avg_px: None, err: None, unresolved: true, coi: None })
                    }
                }
            }
        }
    }
    /// `await wait_for(fut, settle_timeout)`; on timeout `unwatch(coi)` and None.
    async fn wait_settle(&self, f: &Rc<AccountOrdersShared>, coi: i64, w: Watch) -> Option<TerminalInfo> {
        match w {
            Watch::Ready(i) => Some(i),
            Watch::Pending(rx) => match tokio::time::timeout(secs(self.settle_timeout), rx).await {
                Ok(Ok(i)) => Some(i),
                // timeout, or the waiter was dropped (cancelled future): not resolved
                _ => {
                    f.unwatch(coi);
                    None
                }
            },
        }
    }
    /// `_rollback_nonce()` (rows A and B).
    pub async fn rollback_nonce(&self) {
        // PY-QUIRK: venue-lighter.md Q15 — acknowledge_failure never raises, so the resync fallback only
        // runs when the signer / creds are missing (AttributeError in Python).
        match (self.sdk(), self.api_key_index()) {
            (Some(sdk), Some(k)) => sdk.acknowledge_failure(k),
            _ => self.resync_nonce().await,
        }
    }
    /// `_resync_nonce()`: hard refresh bounded by `nonce_resync_timeout`; WARNING `[%s] nonce resync failed: %r`.
    pub async fn resync_nonce(&self) {
        let name = self.conf.label.as_str();
        let (sdk, key) = match (self.sdk(), self.api_key_index()) {
            (Some(s), Some(k)) => (s, k),
            (None, _) => {
                let e = VenueError::new("AttributeError", "'NoneType' object has no attribute 'nonce_manager'");
                log_warning!(names::LIGHTER, "[%s] nonce resync failed: %r", name, PyArg::Repr(e.py_repr()));
                return;
            }
            (Some(_), None) => {
                let e = VenueError::new("AttributeError", "'NoneType' object has no attribute 'api_key_index'");
                log_warning!(names::LIGHTER, "[%s] nonce resync failed: %r", name, PyArg::Repr(e.py_repr()));
                return;
            }
        };
        let r = match tokio::time::timeout(secs(self.timing.nonce_resync_timeout), sdk.hard_refresh_nonce(key)).await {
            Ok(r) => r,
            Err(_) => Err(SdkError::Timeout),
        };
        if let Err(e) = r {
            log_warning!(names::LIGHTER, "[%s] nonce resync failed: %r", name, PyArg::Repr(e.py_repr()));
        }
    }
    /// Shared account-stream state (tests / late_settlement).
    pub fn orders_feed(&self) -> Option<Rc<AccountOrdersShared>> {
        self.orders_feed.borrow().clone()
    }
    /// `sdk.update_*` bounded by 10 s with the venue's resync-on-exception (§4.16, §4.20).
    async fn tx_with_resync<F>(&self, fut: F) -> Result<(Option<RespSendTx>, Option<String>), VenueError>
    where
        F: Future<Output = Result<TxTriple, SdkError>>,
    {
        let r = match tokio::time::timeout(secs(self.timing.leverage_margin_timeout), fut).await {
            Ok(r) => r,
            Err(_) => Err(SdkError::Timeout),
        };
        match r {
            Ok((_tx, resp, err)) => Ok((resp, err)),
            Err(e) => {
                // a timed-out tx leaves the SDK nonce advanced
                self.resync_nonce().await;
                Err(e.to_venue_error())
            }
        }
    }
    /// One attempt of the margin-fraction read (venue_lighter.py:239-252); sets `mmf` then `liq_fee`.
    async fn read_margin_fractions(&self, market_id: i64) -> Result<(f64, f64), VenueError> {
        let d = self.get("/api/v1/orderBookDetails", &[("market_id", market_id.to_string())]).await?;
        let rows = match pyval::get(&d, "order_book_details")? {
            Some(v) => pyval::iter_items(v)?,
            None => Vec::new(),
        };
        // `next(r for r in rows if int(r.get("market_id", self.market_id)) == self.market_id)`
        let mut x: Option<&Value> = None;
        for r in rows {
            if pyval::int_or(pyval::get(r, "market_id")?, market_id)? == market_id {
                x = Some(r);
                break;
            }
        }
        let mmf = match x {
            Some(r) => pyval::float_or(pyval::get(r, "maintenance_margin_fraction")?, 0.0)?,
            None => 0.0,
        } / 1e4;
        if mmf <= 0.0 {
            return Err(VenueError::runtime(format!("no maintenance_margin_fraction for market {market_id}")));
        }
        if let Some(m) = self.market.borrow_mut().as_mut() {
            m.mmf = mmf;
        }
        let liq_fee = match x {
            Some(r) => pyval::float_or(pyval::get(r, "liquidation_fee")?, 0.0)?,
            None => 0.0,
        } / 1e4;
        if let Some(m) = self.market.borrow_mut().as_mut() {
            m.liq_fee = liq_fee;
        }
        Ok((mmf, liq_fee))
    }
    /// `err or getattr(resp, 'message', resp)` rendered with `str()`.
    fn err_or_message(resp: &Option<RespSendTx>, err: &Option<String>) -> String {
        match err {
            Some(e) if !e.is_empty() => e.clone(),
            _ => match resp {
                Some(r) => pyval::py_str(&r.message),
                None => "None".to_string(),
            },
        }
    }
}

/// `asyncio.wait_for(..., timeout=s)` bound: `s <= 0` (and NaN) times out at once; `+inf` or a value too
/// large for a `Duration` waits forever like Python (tokio's `timeout` maps an overflowing deadline to
/// "far future"). Review E (r_e_settle_timeout_*): `inf` used to become 0 s, and e.g. `1e20` panicked.
fn secs(s: f64) -> Duration {
    if s.is_nan() || s <= 0.0 {
        return Duration::ZERO;
    }
    Duration::try_from_secs_f64(s).unwrap_or(Duration::MAX)
}

/// Python `int(round(x))` for a float: ties-to-even; NaN -> ValueError, +-inf -> OverflowError (CPython
/// `float.__round__` messages). Finite values beyond i64 saturate (unreachable for order sizes/prices).
pub fn py_round_int_checked(x: f64) -> Result<i64, VenueError> {
    if x.is_nan() {
        return Err(VenueError::new("ValueError", "cannot convert float NaN to integer"));
    }
    if x.is_infinite() {
        return Err(VenueError::new("OverflowError", "cannot convert float infinity to integer"));
    }
    Ok(pyfmt::py_round_int(x))
}

fn failed(err: String) -> SendResult {
    SendResult { status: "send-failed".to_string(), filled_base: 0.0, avg_px: None, err: Some(err), unresolved: false, coi: None }
}

fn resolved(i: TerminalInfo) -> SendResult {
    SendResult { status: i.status, filled_base: i.filled_base, avg_px: i.avg_px, err: None, unresolved: false, coi: None }
}

#[async_trait(?Send)]
impl Venue for LighterVenue {
    fn id(&self) -> VenueId {
        self.id
    }
    fn name(&self) -> &str {
        &self.conf.label
    }
    fn kind(&self) -> VenueKind {
        VenueKind::Lighter
    }
    fn symbol(&self) -> &str {
        &self.conf.symbol
    }
    fn fee_bps(&self) -> f64 {
        self.conf.fee_bps
    }
    fn maker_fee_bps(&self) -> f64 {
        self.conf.maker_fee_bps
    }
    fn orders_per_min(&self) -> u32 {
        self.conf.orders_per_min.max(0) as u32
    }
    fn conf_cap_usd(&self) -> f64 {
        self.conf.cap_usd
    }
    fn size_decimals(&self) -> u32 {
        self.market.borrow().as_ref().map_or(4, |m| m.size_decimals)
    }
    fn min_base(&self) -> f64 {
        self.market.borrow().as_ref().map_or(0.0, |m| m.min_base)
    }
    fn min_quote(&self) -> f64 {
        self.market.borrow().as_ref().map_or(10.0, |m| m.min_quote)
    }
    fn book(&self) -> SharedBook {
        Rc::clone(&self.book)
    }
    /// venue-lighter.md §4.3 (INFO `[%s] %s market_id=%d px_dec=%d sz_dec=%d min_base=%s min_quote=%s taker_fee=%s`
    /// with the RAW JSON values; `margin: maintenance %.4f, liquidation fee %.4f`; 3 tries sleeping 2/4/6 s).
    async fn load_market(&self) -> Result<(), VenueError> {
        let name = self.conf.label.clone();
        let data = self.get("/api/v1/orderBooks", &[]).await?;
        let books = match pyval::get(&data, "order_books")? {
            Some(v) => pyval::iter_items(v)?.into_iter().cloned().collect::<Vec<Value>>(),
            None => Vec::new(),
        };
        for ob in &books {
            let sym = pyval::get(ob, "symbol")?;
            if sym.and_then(|v| v.as_str()) != Some(self.conf.symbol.as_str()) {
                continue;
            }
            let status = pyval::get(ob, "status")?;
            if status.and_then(|v| v.as_str()) != Some("active") {
                let st = status.map_or_else(|| "None".to_string(), pyval::py_str);
                return Err(VenueError::runtime(format!("[{name}] market status={st}")));
            }
            let market_id = pyval::py_int(pyval::key(ob, "market_id")?)?;
            let price_decimals = pyval::py_int(pyval::key(ob, "supported_price_decimals")?)?;
            let size_decimals = pyval::py_int(pyval::key(ob, "supported_size_decimals")?)?;
            let min_base_raw = pyval::key(ob, "min_base_amount")?;
            let min_base = pyval::py_float(min_base_raw)?;
            let min_quote_raw = pyval::key(ob, "min_quote_amount")?;
            let min_quote = pyval::py_float(min_quote_raw)?;
            self.set_market(LighterMarket {
                market_id,
                price_decimals: price_decimals.max(0) as u32,
                size_decimals: size_decimals.max(0) as u32,
                min_base,
                min_quote,
                mmf: 0.0,
                liq_fee: 0.0,
            });
            let taker_fee = pyval::get(ob, "taker_fee")?.map_or_else(|| "None".to_string(), pyval::py_str);
            log_info!(
                names::LIGHTER,
                "[%s] %s market_id=%d px_dec=%d sz_dec=%d min_base=%s min_quote=%s taker_fee=%s",
                name.as_str(),
                sym.map_or_else(|| "None".to_string(), pyval::py_str),
                market_id,
                price_decimals,
                size_decimals,
                pyval::py_str(min_base_raw),
                pyval::py_str(min_quote_raw),
                taker_fee
            );
            // the risk gate and top-ups need the maintenance fraction: never run without it
            let mut last: Option<VenueError> = None;
            for attempt in 0..3i64 {
                match self.read_margin_fractions(market_id).await {
                    Ok((mmf, liq_fee)) => {
                        log_info!(names::LIGHTER, "[%s] margin: maintenance %.4f, liquidation fee %.4f", name.as_str(), mmf, liq_fee);
                        return Ok(());
                    }
                    Err(e) => {
                        log_warning!(names::LIGHTER, "[%s] margin fractions read failed (%d/3): %r", name.as_str(), attempt + 1, PyArg::Repr(e.py_repr()));
                        last = Some(e);
                        // PY-QUIRK: venue-lighter.md Q16 — sleeps after the last failure too (2+4+6 s).
                        crate::sync::sleep(self.timing.margin_retry_unit * (attempt + 1) as f64).await;
                    }
                }
            }
            let last_repr = last.map_or_else(|| "None".to_string(), |e| e.py_repr());
            return Err(VenueError::runtime(format!("[{name}] margin fractions unavailable — refusing to start without them: {last_repr}")));
        }
        Err(VenueError::runtime(format!("[{name}] {} not found on {}", self.conf.symbol, self.profile.name)))
    }
    /// venue-lighter.md §4.4 (LIVE only): SignerClient + CheckClient; INFO `[%s] signer ready (account %d)`.
    fn init_signer(&self) -> Result<(), VenueError> {
        let name = self.conf.label.as_str();
        let creds = match &self.conf.lighter_creds {
            Some(c) if c.complete() => c.clone(),
            _ => return Err(VenueError::new("AssertionError", format!("[{name}] missing credentials"))),
        };
        let (Some(account_index), Some(api_key_index), Some(key)) = (creds.account_index, creds.api_key_index, creds.api_private_key.as_deref()) else {
            return Err(VenueError::new("AssertionError", format!("[{name}] missing credentials")));
        };
        let lib = resolve_lib_path(&self.opts.signer_lib);
        let signer = SignerClient::new(&self.profile.api_url, account_index, api_key_index, key, self.profile.chain_id, &lib)?;
        if let Some(err) = signer.check_client() {
            return Err(VenueError::runtime(format!("[{name}] API key check failed: {err}")));
        }
        *self.signer.borrow_mut() = Some(Rc::new(signer));
        log_info!(names::LIGHTER, "[%s] signer ready (account %d)", name, account_index);
        Ok(())
    }
    /// no-op (venue_lighter.py:464-465)
    async fn verify_identity(&self) -> Result<(), VenueError> {
        Ok(())
    }
    /// venue-lighter.md §4.16 (10 s; resync on exception; INFO `[%s] leverage set: %dx isolated`).
    async fn set_leverage(&self, lev: u32) -> Result<(), VenueError> {
        let name = self.conf.label.as_str();
        let Some(sdk) = self.sdk() else {
            self.resync_nonce().await;
            return Err(VenueError::new("AttributeError", "'NoneType' object has no attribute 'update_leverage'"));
        };
        let market_id = self.market_id() as i32;
        let (resp, err) = self.tx_with_resync(sdk.update_leverage(market_id, consts::ISOLATED_MARGIN_MODE, lev)).await?;
        if err.is_some() || resp.as_ref().is_some_and(|r| r.venue_code_failed()) {
            if err.as_deref().unwrap_or("None").to_lowercase().contains("nonce") {
                self.resync_nonce().await;
            }
            return Err(VenueError::runtime(format!("[{name}] update_leverage failed: {}", Self::err_or_message(&resp, &err))));
        }
        log_info!(names::LIGHTER, "[%s] leverage set: %dx isolated", name, lev);
        Ok(())
    }
    fn leverage_pending(&self) -> Option<u32> {
        None
    }
    /// `book-hedge` always; `acct-hedge` (AccountOrdersFeed) when `live`, storing the shared state in
    /// `orders_feed`.
    fn start_tasks(&self, feed_stop: Rc<Event>, notify: NotifyFn, live: bool) -> Vec<NamedTask> {
        let connector = Rc::clone(&self.connector.borrow());
        let market_id = self.market_id();
        let book_feed = LighterBookFeed::new(self.id, &self.conf.label, &self.profile.ws_url, market_id, Rc::clone(&self.book), notify, Rc::clone(&connector));
        let stop = Rc::clone(&feed_stop);
        let mut tasks = vec![spawn_named(&format!("book-{}", self.id.key()), async move { book_feed.run(stop).await })];
        if live {
            let shared = AccountOrdersShared::new();
            *self.orders_feed.borrow_mut() = Some(Rc::clone(&shared));
            let sdk = self.sdk();
            let key = self.api_key_index().unwrap_or(-1);
            let token: AuthTokenFn = Rc::new(move || match &sdk {
                Some(s) => s.create_auth_token(key),
                None => Err("'NoneType' object has no attribute 'create_auth_token_with_expiry'".to_string()),
            });
            let feed = AccountOrdersFeed {
                name: self.conf.label.clone(),
                ws_url: self.profile.ws_url.clone(),
                market_id,
                account_index: self.conf.lighter_creds.as_ref().and_then(|c| c.account_index).unwrap_or(-1),
                token,
                shared,
                connector,
                timing: self.timing.account_feed,
                backoff: Backoff::default(),
            };
            let stop = Rc::clone(&feed_stop);
            tasks.push(spawn_named(&format!("acct-{}", self.id.key()), async move { feed.run(stop).await }));
        } else {
            self.public_only.set(true);
        }
        tasks
    }
    /// `orders_feed is not None and orders_feed.ready.is_set()`.
    fn ready_to_trade(&self) -> bool {
        match self.orders_feed.borrow().as_ref() {
            Some(f) => f.ready.is_set(),
            // DEVIATION: brief (SHADOW) — without the account stream (start_tasks(live=False)) the venue
            // reports the PUBLIC book feed state instead of Python's constant False (record-only mode is
            // not used by the default setup; ShadowVenue may override this anyway, DESIGN §4).
            None => self.public_only.get() && self.book.borrow().ready,
        }
    }
    /// venue-lighter.md §4.8 (no `px <= 0` guard).
    fn px_round(&self, px: f64, round_up: bool) -> f64 {
        pyfmt::px_round_grid(px, self.price_decimals() as i32, round_up)
    }
    /// venue-lighter.md §4.11: STREAM_DOWN check first (no coi consumed), then `_send_taker_coi`, `coi` attached.
    async fn send_taker(&self, is_buy: bool, qty: f64, limit_px: f64, reduce_only: bool) -> Result<SendResult, VenueError> {
        if let Some(f) = self.orders_feed() {
            if !f.ready.is_set() && !f.ready.wait_timeout(self.timing.stream_wait).await {
                // never send into a dead settlement stream: nothing signed, no nonce, no coi
                return Ok(failed(STREAM_DOWN_ERR.to_string()));
            }
        }
        let coi = self.next_coi();
        let mut res = self.send_taker_coi(coi, is_buy, qty, limit_px, reduce_only).await?;
        res.coi = Some(coi);
        Ok(res)
    }
    /// venue-lighter.md §4.21: `float(sign or 1.0) * float(position or 0.0)` (-0.0 possible, Q-negzero).
    async fn fetch_position(&self) -> Result<f64, VenueError> {
        let Some(acct) = self.account().await? else {
            return Err(VenueError::runtime(format!("[{}] account not found", self.conf.label)));
        };
        let market_id = self.market_id();
        for p in positions(&acct)? {
            if pyval::int_or(pyval::get(p, "market_id")?, -1)? == market_id {
                // PY-QUIRK: venue-lighter.md §4.21 — sign -1 with position 0 gives -0.0.
                return Ok(pyval::float_or(pyval::get(p, "sign")?, 1.0)? * pyval::float_or(pyval::get(p, "position")?, 0.0)?);
            }
        }
        Ok(0.0)
    }
    /// venue-lighter.md §4.19 (uses `risk::lighter_leg`).
    async fn fetch_margin(&self) -> Result<Option<MarginSnap>, VenueError> {
        let Some(acct) = self.account().await? else {
            return Ok(None);
        };
        let market_id = self.market_id();
        let (mmf, liq_fee) = self.margin_fractions();
        let mut found: Option<&Value> = None;
        for x in positions(&acct)? {
            if pyval::int_or(pyval::get(x, "market_id")?, -1)? == market_id {
                found = Some(x);
                break;
            }
        }
        let leg = match found {
            Some(p) if pyval::truthy(p) && pyval::float_or(pyval::get(p, "position")?, 0.0)? != 0.0 => {
                crate::risk::lighter_leg(p, &self.conf.symbol, mmf, liq_fee)
            }
            _ => Leg::flat("lighter", &self.conf.symbol, mmf, liq_fee),
        };
        let free = pyval::float_or(pyval::get(&acct, "available_balance")?, 0.0)?;
        let equity = pyval::float_or(pyval::get(&acct, "total_asset_value")?, 0.0)?;
        Ok(Some(MarginSnap { leg, free, equity, ts: clock::now() }))
    }
    /// venue-lighter.md §4.18.
    async fn fetch_equity(&self) -> Result<Option<(f64, Option<f64>)>, VenueError> {
        let Some(acct) = self.account().await? else {
            return Ok(None);
        };
        let equity = pyval::float_or(pyval::get(&acct, "total_asset_value")?, 0.0)?;
        let free = pyval::float_or(pyval::get(&acct, "available_balance")?, 0.0)?;
        Ok(Some((equity, Some(free))))
    }
    /// venue-lighter.md §4.20 (WARNING `[%s] isolated margin +$%.2f on market %d`).
    async fn add_isolated_margin(&self, usd: f64) -> Result<(), VenueError> {
        let name = self.conf.label.as_str();
        let Some(sdk) = self.sdk() else {
            self.resync_nonce().await;
            return Err(VenueError::new("AttributeError", "'NoneType' object has no attribute 'update_margin'"));
        };
        let market_id = self.market_id();
        let (resp, err) = self.tx_with_resync(sdk.update_margin(market_id as i32, usd, consts::ISOLATED_MARGIN_ADD_COLLATERAL)).await?;
        if err.is_some() || resp.as_ref().is_some_and(|r| r.venue_code_failed()) {
            if err.as_deref().unwrap_or("None").to_lowercase().contains("nonce") {
                self.resync_nonce().await;
            }
            return Err(VenueError::runtime(format!("[{name}] update_margin failed: {}", Self::err_or_message(&resp, &err))));
        }
        log_warning!(names::LIGHTER, "[%s] isolated margin +$%.2f on market %d", name, usd, market_id);
        Ok(())
    }
    /// engine.py:1112-1117 Lighter part: `avg_entry_price` of the market row when position != 0.
    async fn entry_px(&self) -> Result<Option<f64>, VenueError> {
        let acct = self.account().await?.unwrap_or(Value::Null);
        let market_id = self.market_id();
        if !pyval::truthy(&acct) {
            return Ok(None);
        }
        for p in positions(&acct)? {
            if pyval::int_or(pyval::get(p, "market_id")?, -1)? == market_id && pyval::float_or(pyval::get(p, "position")?, 0.0)? != 0.0 {
                // `float(avg_entry_price or 0) or None`
                return Ok(pyfmt::truthy(Some(pyval::float_or(pyval::get(p, "avg_entry_price")?, 0.0)?)));
            }
        }
        Ok(None)
    }
    fn late_settlement(&self, coi: i64) -> Option<TerminalInfo> {
        self.orders_feed.borrow().as_ref().and_then(|f| f.late_settlement(coi))
    }
    /// venue-lighter.md §4.7: `GET /` on the SDK client, 5 s; DEBUG on failure; no-op without signer.
    async fn warm_http(&self) {
        let Some(sdk) = self.sdk() else {
            return;
        };
        let r = match tokio::time::timeout(secs(self.timing.keepalive_timeout), sdk.root_status()).await {
            Ok(r) => r,
            Err(_) => Err(SdkError::Timeout),
        };
        if let Err(e) = r {
            log_debug!(names::LIGHTER, "[%s] keepalive ping failed: %r", self.conf.label.as_str(), PyArg::Repr(e.py_repr()));
        }
    }
    /// venue-lighter.md §4.22.
    async fn close(&self) {
        let _ = &self.http;
        if let Some(sdk) = self.sdk() {
            sdk.close().await;
        }
    }
}

/// `acct.get("positions") or []` as a list of rows.
fn positions(acct: &Value) -> Result<Vec<&Value>, VenueError> {
    match pyval::get(acct, "positions")? {
        Some(v) => pyval::iter_items(v),
        None => Ok(Vec::new()),
    }
}

// =============================================================================================
// Python semantics on JSON values (dict.get, truthiness, int(), float(), str(), repr())
// =============================================================================================

/// Python operations on `json.loads` values, with the exception classes Python raises.
pub mod pyval {
    use crate::pyfmt;
    use crate::venue::VenueError;
    use serde_json::Value;

    /// `type(v).__name__`.
    pub fn type_name(v: &Value) -> &'static str {
        match v {
            Value::Null => "NoneType",
            Value::Bool(_) => "bool",
            Value::Number(n) => {
                if n.is_f64() {
                    "float"
                } else {
                    "int"
                }
            }
            Value::String(_) => "str",
            Value::Array(_) => "list",
            Value::Object(_) => "dict",
        }
    }

    /// Python truthiness.
    pub fn truthy(v: &Value) -> bool {
        match v {
            Value::Null => false,
            Value::Bool(b) => *b,
            Value::Number(n) => n.as_f64().is_some_and(|x| x != 0.0),
            Value::String(s) => !s.is_empty(),
            Value::Array(a) => !a.is_empty(),
            Value::Object(o) => !o.is_empty(),
        }
    }

    /// `v == n` for a Python int `n` (`200.0 == 200` is True; `True == 1`).
    pub fn eq_int(v: &Value, n: i64) -> bool {
        match v {
            Value::Number(x) => x.as_i64().map_or_else(|| x.as_f64() == Some(n as f64), |i| i == n),
            Value::Bool(b) => (*b as i64) == n,
            _ => false,
        }
    }

    /// `str(v)`.
    pub fn py_str(v: &Value) -> String {
        match v {
            Value::String(s) => s.clone(),
            _ => py_repr(v),
        }
    }

    /// `repr(v)`.
    pub fn py_repr(v: &Value) -> String {
        match v {
            Value::Null => "None".to_string(),
            Value::Bool(true) => "True".to_string(),
            Value::Bool(false) => "False".to_string(),
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    i.to_string()
                } else if let Some(u) = n.as_u64() {
                    u.to_string()
                } else {
                    pyfmt::repr_f64(n.as_f64().unwrap_or(f64::NAN))
                }
            }
            Value::String(s) => pyfmt::repr_str(s),
            Value::Array(a) => format!("[{}]", a.iter().map(py_repr).collect::<Vec<_>>().join(", ")),
            Value::Object(o) => format!("{{{}}}", o.iter().map(|(k, v)| format!("{}: {}", pyfmt::repr_str(k), py_repr(v))).collect::<Vec<_>>().join(", ")),
        }
    }

    fn no_attr(v: &Value, attr: &str) -> VenueError {
        VenueError::new("AttributeError", format!("'{}' object has no attribute '{attr}'", type_name(v)))
    }

    /// `v.get(key)` (Some(Null) when the key holds JSON null; AttributeError on a non-dict).
    pub fn get<'a>(v: &'a Value, key: &str) -> Result<Option<&'a Value>, VenueError> {
        match v {
            Value::Object(m) => Ok(m.get(key)),
            other => Err(no_attr(other, "get")),
        }
    }

    /// `v[key]` (KeyError when missing; TypeError on a non-dict).
    pub fn key<'a>(v: &'a Value, key: &str) -> Result<&'a Value, VenueError> {
        match v {
            Value::Object(m) => m.get(key).ok_or_else(|| VenueError::new("KeyError", pyfmt::repr_str(key))),
            other => Err(VenueError::new("TypeError", format!("'{}' object is not subscriptable", type_name(other)))),
        }
    }

    /// `for x in (v or [])` where every `x` is then used as a dict: falsy -> empty, list -> items; a truthy
    /// dict / str yields keys / characters (Python then fails on `.get`: AttributeError); numbers are not
    /// iterable (TypeError).
    pub fn iter_items(v: &Value) -> Result<Vec<&Value>, VenueError> {
        if !truthy(v) {
            return Ok(Vec::new());
        }
        match v {
            Value::Array(a) => Ok(a.iter().collect()),
            Value::Object(_) | Value::String(_) => Err(VenueError::new("AttributeError", "'str' object has no attribute 'get'")),
            other => Err(VenueError::new("TypeError", format!("'{}' object is not iterable", type_name(other)))),
        }
    }

    /// Alias used by the account feed (`for o in lst or []`).
    pub fn iter_or_empty(v: &Value) -> Result<Vec<&Value>, VenueError> {
        iter_items(v)
    }

    /// Python `int(v)`.
    pub fn py_int(v: &Value) -> Result<i64, VenueError> {
        match v {
            Value::Bool(b) => Ok(*b as i64),
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Ok(i)
                } else if let Some(u) = n.as_u64() {
                    Ok(u as i64)
                } else {
                    let f = n.as_f64().unwrap_or(f64::NAN);
                    if f.is_nan() {
                        Err(VenueError::new("ValueError", "cannot convert float NaN to integer"))
                    } else if f.is_infinite() {
                        Err(VenueError::new("OverflowError", "cannot convert float infinity to integer"))
                    } else {
                        Ok(f.trunc() as i64)
                    }
                }
            }
            Value::String(s) => pyfmt::py_int_parse(s).ok_or_else(|| VenueError::new("ValueError", format!("invalid literal for int() with base 10: {}", pyfmt::repr_str(s)))),
            other => Err(VenueError::new(
                "TypeError",
                format!("int() argument must be a string, a bytes-like object or a real number, not '{}'", type_name(other)),
            )),
        }
    }

    /// Python `float(v)`.
    pub fn py_float(v: &Value) -> Result<f64, VenueError> {
        match v {
            Value::Bool(b) => Ok(if *b { 1.0 } else { 0.0 }),
            Value::Number(n) => Ok(n.as_f64().unwrap_or(f64::NAN)),
            Value::String(s) => pyfmt::py_float_parse(s).ok_or_else(|| VenueError::new("ValueError", format!("could not convert string to float: {}", pyfmt::repr_str(s)))),
            other => Err(VenueError::new("TypeError", format!("float() argument must be a string or a real number, not '{}'", type_name(other)))),
        }
    }

    /// `float(x or default)` for `x = d.get(k)`.
    pub fn float_or(v: Option<&Value>, default: f64) -> Result<f64, VenueError> {
        match v {
            Some(x) if truthy(x) => py_float(x),
            _ => Ok(default),
        }
    }

    /// `int(d.get(k, default))`: missing -> default; present (even null) -> `int(value)`.
    pub fn int_or(v: Option<&Value>, default: i64) -> Result<i64, VenueError> {
        match v {
            None => Ok(default),
            Some(x) => py_int(x),
        }
    }

    /// `json.dumps(s)` (default `ensure_ascii=True`).
    pub fn json_dumps_str(s: &str) -> String {
        let mut out = String::with_capacity(s.len() + 2);
        out.push('"');
        for c in s.chars() {
            match c {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                '\u{08}' => out.push_str("\\b"),
                '\u{0c}' => out.push_str("\\f"),
                c if (c as u32) < 0x20 || (c as u32) > 0x7e => {
                    let mut buf = [0u16; 2];
                    for u in c.encode_utf16(&mut buf) {
                        out.push_str(&format!("\\u{:04x}", u));
                    }
                }
                c => out.push(c),
            }
        }
        out.push('"');
        out
    }
}
