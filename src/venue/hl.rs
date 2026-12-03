//! [D] Hyperliquid builder-dex `io` venue (`entropy_arb/venue_hl.py`).
//!
//! Spec: venue-hl.md (all sections; §0 live facts: io dex index 10, io:TKN universe index 10, asset id
//! 200010 DERIVED at startup, szDecimals 1, maxLev 3, isolated-only), CH-1 (reduce_only=True IS used),
//! CH-2 (keyless shadow must report ready), CH-3 (engine-visible attributes); INDEX.md §3.1.
//! Logger name `hl` (feeds log as `feeds`).
//!
//! READS (`/info`): perpDexs, meta, clearinghouseState, spotClearinghouseState, portfolio, orderStatus,
//! userRole, activeAssetData, exchangeStatus. WRITES (`/exchange`, LIVE only): order, updateLeverage,
//! updateIsolatedMargin. Every request: JSON POST, total timeout 10 s, no retry.
//!
//! SHADOW safety: every write path needs the signer installed by `init_signer`, which only LIVE mode ever
//! calls (`ShadowVenue` never forwards it, and the shadow config carries no private key). Without a signer
//! `send_taker` fails its assert, `set_leverage` / `add_isolated_margin` / `verify_identity` return an
//! error, and `post_exchange` refuses to POST at all — no `/exchange` request can leave a keyless process.
//!
//! Python dynamic-typing semantics of the JSON handling (`x.get`, `x or {}`, `"k" in st`, `float(..)`,
//! `str(dict)`) are reproduced by the small `py_*` helpers at the bottom, so the exceptions Python would
//! raise on odd shapes surface as `Err(VenueError)` with the same class (venue-hl.md §6.3, §12.9).

use crate::book::{OrderBook, SharedBook};
use crate::config::VenueConf;
use crate::feeds::hl::HlBookFeed;
use crate::logfmt::names;
use crate::pyfmt::{self, PyArg};
use crate::sync::{self, Event, NamedTask};
use crate::venue::hl_sign::{self, Action, Cloid, CloidCounter, HlAccount, NonceAllocator, OrderWire};
use crate::venue::{HttpClient, Leg, MarginSnap, NotifyFn, SendResult, TerminalInfo, Venue, VenueError, VenueId, VenueKind};
use async_trait::async_trait;
use serde_json::{json, Value};
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

/// venue_hl.py:33 `INFO_TIMEOUT`.
pub const INFO_TIMEOUT_SEC: f64 = 10.0;
/// venue_hl.py:102 — the HL $10 minimum order value (never read from the API).
pub const HL_MIN_QUOTE: f64 = 10.0;
/// `_poll_cloid` sleep between polls (venue_hl.py:254, 265).
pub const POLL_SLEEP_SEC: f64 = 0.5;
/// Hyperliquid base tier-0 taker fee (bps) used to compute HIP-3 builder-dex effective taker fees:
/// `base_dex = HL_BASE_TAKER_FEE_BPS * (1.0 + deployer_fee_scale)` and `0.1 * base_dex` when
/// `growthMode == "enabled"` (90% discount, e.g. `xyz` with scale `1.0` -> `0.9` bps vs `9.0` bps).
pub const HL_BASE_TAKER_FEE_BPS: f64 = 4.5;

/// Live HIP-3 fee parameters derived from HL `meta` (`growthMode` + `deployerFeeScale`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct HlLiveFeeInfo {
    pub growth_mode_enabled: bool,
    pub deployer_fee_scale: f64,
    pub effective_taker_fee_bps: f64,
}

/// Parse live effective taker fee info from a single HL `meta.universe[i]` asset object.
/// `deployerFeeScale` defaults to `1.0` when absent/unparseable; `growthMode == "enabled"`
/// applies the 90% HIP-3 growth-mode discount (`/ 10.0`).
pub fn parse_asset_live_fee(asset: &Value) -> HlLiveFeeInfo {
    let growth_mode_enabled = asset
        .get("growthMode")
        .and_then(Value::as_str)
        .is_some_and(|s| s == "enabled");
    let deployer_fee_scale = asset
        .get("deployerFeeScale")
        .and_then(|v| {
            v.as_f64()
                .or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))
        })
        .filter(|v| v.is_finite() && *v >= 0.0)
        .unwrap_or(1.0);
    let base_dex = HL_BASE_TAKER_FEE_BPS * (1.0 + deployer_fee_scale);
    let effective_taker_fee_bps = if growth_mode_enabled {
        base_dex / 10.0
    } else {
        base_dex
    };
    HlLiveFeeInfo {
        growth_mode_enabled,
        deployer_fee_scale,
        effective_taker_fee_bps,
    }
}

/// Look up `(hl_dex, symbol)` in a raw HL `{"type":"meta","dex":...}` response and compute its
/// live effective taker fee info.
pub fn live_fee_from_meta(meta: &Value, hl_dex: &str, symbol: &str) -> Option<HlLiveFeeInfo> {
    let universe = meta.get("universe")?.as_array()?;
    let want = format!("{hl_dex}:{symbol}");
    for a in universe {
        if a.get("name")
            .and_then(Value::as_str)
            .is_some_and(|n| n == want || n == symbol)
        {
            return Some(parse_asset_live_fee(a));
        }
    }
    None
}

/// Market metadata set by `load_market` (venue_hl.py:115-140).
#[derive(Debug, Clone, PartialEq)]
pub struct HlMarket {
    /// `"io:TKN"` (first universe entry named `io:TKN` or `TKN`).
    pub coin: String,
    /// `110000 + (dex_index - 1) * 10000 + idx`.
    pub asset_id: i64,
    pub size_decimals: u32,
    /// `10 ** -size_decimals`
    pub min_base: f64,
    pub max_leverage: i64,
    /// Live fee info parsed from `meta` when `hl_dex == "xyz"` or fee fields are present.
    pub live_fee: Option<HlLiveFeeInfo>,
}

/// `_post_exchange` outcome (venue_hl.py:320-334).
#[derive(Debug, Clone, PartialEq)]
pub enum ExchangeOutcome {
    /// 2xx/1xx/3xx with a JSON body (may be a non-object: `_parse` then raises).
    Body(serde_json::Value),
    /// 429 -> `RATE_LIMITED: HTTP 429 {text[:150]}`; other 4xx -> `HTTP {status}: {text[:250]}`
    /// (code-point slices).
    Err(String),
    /// 5xx, timeout, client error, bad JSON -> unknown outcome (poll by cloid).
    Unresolved,
}

/// Text of the refusal returned by `post_exchange` when no signer is installed (SHADOW / keyless).
pub const NO_SIGNER_REFUSAL: &str = "refused: no HL signer installed (shadow/keyless) — /exchange POST blocked";

/// The Entropy venue. Engine-owned fields (position, cash, ...) are NOT here (see `engine::VenueState`).
pub struct HlVenue {
    id: VenueId,
    conf: VenueConf,
    api_url: String,
    ws_url: String,
    http: HttpClient,
    settle_timeout: f64,
    /// replaces the class attribute `HLVenue.use_bbo` (engine.py:192)
    use_bbo: bool,
    book: SharedBook,
    market: RefCell<Option<HlMarket>>,
    account: RefCell<Option<HlAccount>>,
    leverage_pending: Cell<Option<u32>>,
    /// `include_core_equity` (True for the default setup; only cleared when the hedge is HL on the same account).
    include_core_equity: Cell<bool>,
    cloids: RefCell<Option<CloidCounter>>,
}

impl HlVenue {
    /// venue_hl.py:74-106. No I/O. `book` starts empty.
    pub fn new(
        id: VenueId,
        conf: VenueConf,
        api_url: String,
        ws_url: String,
        http: HttpClient,
        settle_timeout_sec: f64,
        use_bbo: bool,
    ) -> Self {
        HlVenue {
            id,
            conf,
            api_url,
            ws_url,
            http,
            settle_timeout: settle_timeout_sec,
            use_bbo,
            book: OrderBook::shared(),
            market: RefCell::new(None),
            account: RefCell::new(None),
            leverage_pending: Cell::new(None),
            include_core_equity: Cell::new(true),
            // `secrets.randbits(96) << 32`; an OS RNG failure is retried lazily in `wire()`.
            cloids: RefCell::new(CloidCounter::new_random().ok()),
        }
    }

    /// `_info(payload)` (venue_hl.py:108-113): POST `{api_url}/info`, 10 s, `raise_for_status`, JSON.
    pub async fn info(&self, payload: serde_json::Value) -> Result<serde_json::Value, VenueError> {
        let url = format!("{}/info", self.api_url);
        let resp = self
            .http
            .post(&url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(hl_sign::py_json_dumps(&payload))
            .timeout(Duration::from_secs_f64(INFO_TIMEOUT_SEC))
            .send()
            .await
            .map_err(map_reqwest_err)?;
        let status = resp.status();
        if status.as_u16() >= 400 {
            // aiohttp ClientResponseError: "{status}, message={reason!r}, url={url!r}"
            let reason = status.canonical_reason().unwrap_or("");
            return Err(VenueError::http(
                "ClientResponseError",
                status.as_u16(),
                format!("{}, message={}, url={}", status.as_u16(), pyfmt::repr_str(reason), pyfmt::repr_str(&url)),
            ));
        }
        // aiohttp `json()`: `ctype = headers.get(CONTENT_TYPE, "").lower()` (the whole header, parameters
        // included; "" when absent) is checked FIRST, then an empty (stripped) body returns None.
        let ctype = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|h| h.to_str().ok())
            .map(|s| s.to_lowercase())
            .unwrap_or_default();
        let bytes = resp.bytes().await.map_err(map_reqwest_err)?;
        if !is_json_mimetype(&ctype) {
            return Err(VenueError::http(
                "ContentTypeError",
                status.as_u16(),
                format!(
                    "{}, message={}, url={}",
                    status.as_u16(),
                    pyfmt::repr_str(&format!("Attempt to decode JSON with unexpected mimetype: {ctype}")),
                    pyfmt::repr_str(&url)
                ),
            ));
        }
        let stripped = trim_ascii_ws(&bytes);
        if stripped.is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_slice(stripped).map_err(|e| VenueError::new("JSONDecodeError", e.to_string()))
    }

    /// `_query_address()` (venue_hl.py:518-522): signer account's query address, else
    /// `conf.hl_creds.account_address.lower()` (SHADOW: injected from `--hl-address`), else None.
    pub fn query_address(&self) -> Option<String> {
        if let Some(a) = self.account.borrow().as_ref() {
            return Some(a.query_address.clone());
        }
        match &self.conf.hl_creds {
            Some(c) => match c.account_address.as_deref() {
                Some(a) if !a.is_empty() => Some(a.to_lowercase()),
                _ => None,
            },
            None => None,
        }
    }

    /// Loaded market (None before `load_market`).
    pub fn market(&self) -> Option<HlMarket> {
        self.market.borrow().clone()
    }

    /// `v.coin` (`""` before `load_market`).
    pub fn coin(&self) -> String {
        self.market.borrow().as_ref().map(|m| m.coin.clone()).unwrap_or_default()
    }

    /// `v.asset_id` (-1 before `load_market`).
    pub fn asset_id(&self) -> i64 {
        self.market.borrow().as_ref().map(|m| m.asset_id).unwrap_or(-1)
    }

    /// `v.max_leverage` (0 before `load_market`).
    pub fn max_leverage(&self) -> i64 {
        self.market.borrow().as_ref().map(|m| m.max_leverage).unwrap_or(0)
    }

    /// `v.conf.hl_dex`.
    pub fn hl_dex(&self) -> &str {
        &self.conf.hl_dex
    }

    /// `v.include_core_equity` (True for the default setup).
    pub fn include_core_equity(&self) -> bool {
        self.include_core_equity.get()
    }

    /// `v.include_core_equity = flag` (engine.py:267-270; only when two HL venues share an account).
    pub fn set_include_core_equity(&self, flag: bool) {
        self.include_core_equity.set(flag)
    }

    /// `account is not None`.
    pub fn has_signer(&self) -> bool {
        self.account.borrow().is_some()
    }

    /// `account.describe()` when a signer is installed.
    pub fn describe_signer(&self) -> Option<String> {
        self.account.borrow().as_ref().map(HlAccount::describe)
    }

    /// Test hook: replace the random cloid base (`self._cloid = base`; the next cloid is `base + 1`).
    pub fn set_cloid_base(&self, base: u128) {
        *self.cloids.borrow_mut() = Some(CloidCounter::with_base(base));
    }

    fn next_cloid(&self) -> Result<Cloid, VenueError> {
        let mut slot = self.cloids.borrow_mut();
        if slot.is_none() {
            *slot = Some(CloidCounter::new_random()?);
        }
        match slot.as_ref() {
            Some(c) => Ok(c.next()),
            None => Err(VenueError::new("OSError", "no cloid counter")),
        }
    }

    /// `_wire(is_buy, qty, limit_px, reduce_only)` (venue_hl.py:199-206): next cloid, `sz = round(qty, 8)`,
    /// limit_px NOT re-rounded, tif `Ioc`.
    pub fn wire(&self, is_buy: bool, qty: f64, limit_px: f64, reduce_only: bool) -> Result<(OrderWire, Cloid), VenueError> {
        let cloid = self.next_cloid()?; // consumed even if the wire conversion raises (venue-hl §5.1)
        let sz = pyfmt::py_round(qty, 8);
        let wire = hl_sign::order_request_to_order_wire(self.asset_id(), is_buy, sz, limit_px, reduce_only, "Ioc", Some(cloid))?;
        Ok((wire, cloid))
    }

    /// `_signed(wires)` (venue_hl.py:208-215): order action, nonce AFTER the cloid, sign, 5-key body.
    pub fn signed(&self, wires: Vec<OrderWire>) -> Result<serde_json::Value, VenueError> {
        self.sign_action(&Action::order(wires))
    }

    /// Sign an arbitrary action with the next nonce and wrap it in the `/exchange` body
    /// (`set_leverage`, `add_isolated_margin`; venue_hl.py:372-378 / 478-594).
    pub fn sign_action(&self, action: &Action) -> Result<serde_json::Value, VenueError> {
        let acct = self.account.borrow();
        let acct = acct.as_ref().ok_or_else(|| no_account_err("nonces"))?;
        // int(time.time() * 1000): truncation toward zero
        let nonce = acct.nonces.next((crate::clock::now() * 1000.0) as i64);
        let nonce_u = u64::try_from(nonce).map_err(|_| VenueError::new("OverflowError", "can't convert negative int to unsigned"))?;
        let sig = hl_sign::sign_l1_action(&acct.wallet, action, nonce_u, acct.is_mainnet)?;
        Ok(hl_sign::exchange_body(action, nonce_u, &sig))
    }

    /// `_post_exchange(payload)` (venue_hl.py:320-334). LIVE only.
    pub async fn post_exchange(&self, payload: serde_json::Value) -> ExchangeOutcome {
        if self.account.borrow().is_none() {
            // DEVIATION: unreachable in Python (nothing can be signed without a signer). Defence in depth
            // for SHADOW: a keyless process never POSTs to /exchange.
            return ExchangeOutcome::Err(NO_SIGNER_REFUSAL.to_string());
        }
        let url = format!("{}/exchange", self.api_url);
        let resp = match self
            .http
            .post(&url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(hl_sign::py_json_dumps(&payload))
            .timeout(Duration::from_secs_f64(INFO_TIMEOUT_SEC))
            .send()
            .await
        {
            Ok(r) => r,
            Err(_) => return ExchangeOutcome::Unresolved, // asyncio.TimeoutError / aiohttp.ClientError
        };
        let status = resp.status().as_u16();
        let bytes = match resp.bytes().await {
            Ok(b) => b,
            Err(_) => return ExchangeOutcome::Unresolved, // ClientPayloadError / timeout while reading
        };
        let text = match String::from_utf8(bytes.to_vec()) {
            Ok(t) => t,
            Err(e) => {
                // DEVIATION (venue-hl §6.2 quirk / §12.9): Python's UnicodeDecodeError escapes and the engine
                // turns it into send-failed / unresolved=False; returning it as `err` gives the same outcome.
                return ExchangeOutcome::Err(format!("UnicodeDecodeError('utf-8', {})", pyfmt::repr_str(&e.to_string())));
            }
        };
        if status == 429 {
            return ExchangeOutcome::Err(format!("RATE_LIMITED: HTTP 429 {}", take_chars(&text, 150)));
        }
        if (400..500).contains(&status) {
            return ExchangeOutcome::Err(format!("HTTP {}: {}", status, take_chars(&text, 250)));
        }
        if status >= 500 {
            return ExchangeOutcome::Unresolved;
        }
        match serde_json::from_str::<Value>(&text) {
            Ok(v) => ExchangeOutcome::Body(v),
            Err(_) => ExchangeOutcome::Unresolved, // json.JSONDecodeError
        }
    }

    /// `_parse(body)` (venue_hl.py:336-367). `Err` = what Python RAISES (non-dict body -> AttributeError,
    /// numeric status entry -> TypeError); see venue-hl.md §6.3 for the string-vs-object `in` quirk.
    pub fn parse(body: &serde_json::Value) -> Result<SendResult, VenueError> {
        fn fail(msg: String) -> SendResult {
            let low = msg.to_lowercase();
            if low.contains("rate limit") || low.contains("too many") {
                return SendResult::send_failed(format!("RATE_LIMITED: {msg}"));
            }
            SendResult::send_failed(msg)
        }
        let status = py_get(body, "status")?;
        if status.is_some_and(|s| s.as_str() == Some("err")) {
            let resp = py_get(body, "response")?;
            return Ok(fail(py_str_opt(resp)));
        }
        if status.is_none_or(|s| s.as_str() != Some("ok")) {
            return Ok(fail(format!("unexpected response: {}", take_chars(&py_str(body), 200))));
        }
        // try: st = body["response"]["data"]["statuses"][0] except (KeyError, IndexError, TypeError)
        let st = match py_key(body, "response")
            .and_then(|r| py_key(r, "data"))
            .and_then(|d| py_key(d, "statuses"))
            .and_then(|s| py_index(s, 0))
        {
            Ok(st) => st,
            Err(_) => return Ok(fail(format!("malformed response: {}", take_chars(&py_str(body), 200)))),
        };
        if py_contains(&st, "filled")? {
            let f = py_key(&st, "filled")?;
            let filled_base = py_float_or(py_get(f, "totalSz")?, 0.0)?;
            let avg_px = match py_get(f, "avgPx")? {
                Some(v) if py_truthy(v) => Some(py_float(py_key(f, "avgPx")?)?),
                _ => None,
            };
            return Ok(SendResult { status: "filled".to_string(), filled_base, avg_px, err: None, unresolved: false, coi: None });
        }
        if py_contains(&st, "error")? {
            let msg = py_str(py_key(&st, "error")?);
            if msg.to_lowercase().contains("could not immediately match") {
                return Ok(SendResult { status: "canceled".to_string(), filled_base: 0.0, avg_px: None, err: None, unresolved: false, coi: None });
            }
            return Ok(fail(msg));
        }
        if py_contains(&st, "resting")? {
            return Ok(SendResult { status: "resting?".to_string(), filled_base: 0.0, avg_px: None, err: None, unresolved: true, coi: None });
        }
        Ok(fail(format!("unknown status: {}", take_chars(&py_str(&st), 150))))
    }

    /// `_poll_cloid(cloid)` (venue_hl.py:237-266): poll orderStatus every 0.5 s until `settle_timeout`
    /// (deadline checked only at the loop top); avg_px always None; coin mismatch -> ERROR log and retry.
    /// `Err` only where Python raises outside its try (a truthy non-dict `orderStatus` body / `order`).
    pub async fn poll_cloid(&self, cloid: Cloid) -> Result<SendResult, VenueError> {
        let coin = self.coin();
        let deadline = crate::clock::now() + self.settle_timeout;
        while crate::clock::now() < deadline {
            // `self.account.query_address` is inside the try: no signer -> AttributeError -> st = None
            let user = self.account.borrow().as_ref().map(|a| a.query_address.clone());
            let st = match user {
                Some(u) => self.info(json!({"type": "orderStatus", "user": u, "oid": cloid.to_raw()})).await.ok(),
                None => None,
            };
            if let Some(st) = st.as_ref().filter(|v| py_truthy(v)) {
                if py_get(st, "status")?.is_some_and(|s| s.as_str() == Some("order")) {
                    let o = py_or_empty(py_get(st, "order")?);
                    let status = match py_get_from(o, "status")? {
                        None => String::new(),
                        Some(v) => py_str(v),
                    };
                    let inner = py_or_empty(py_get_from(o, "order")?);
                    let inner_coin = py_get_from(inner, "coin")?;
                    let coin_ok = match inner_coin {
                        None | Some(Value::Null) => true,
                        Some(Value::String(c)) => *c == coin,
                        Some(_) => false,
                    };
                    if !coin_ok {
                        crate::log_error!(
                            names::HL,
                            "[%s] cloid poll returned %s order — ignoring",
                            self.name(),
                            PyArg::Repr(py_str_opt(inner_coin))
                        );
                        sync::sleep(POLL_SLEEP_SEC).await;
                        continue;
                    }
                    // try: max(float(origSz or 0) - float(sz or 0), 0.0) except (TypeError, ValueError): 0.0
                    let filled = match (py_float_or(py_get_from(inner, "origSz")?, 0.0), py_float_or(py_get_from(inner, "sz")?, 0.0)) {
                        (Ok(a), Ok(b)) => py_max(a - b, 0.0),
                        _ => 0.0,
                    };
                    if status != "open" {
                        return Ok(SendResult { status, filled_base: filled, avg_px: None, err: None, unresolved: false, coi: None });
                    }
                }
            }
            sync::sleep(POLL_SLEEP_SEC).await;
        }
        Ok(SendResult { status: "timeout".to_string(), filled_base: 0.0, avg_px: None, err: None, unresolved: true, coi: None })
    }

    /// `clearinghouseState` for `dex` (venue_hl.py:570, 586, 598). `user` = `_query_address()` (JSON null
    /// when unknown, exactly like Python's `None`).
    pub async fn clearinghouse_state(&self, dex: &str) -> Result<serde_json::Value, VenueError> {
        let user = self.query_address();
        self.info(json!({"type": "clearinghouseState", "user": user, "dex": dex})).await
    }

    /// `(err or body or "unresolved")` + the `(body or {}).get("status") != "ok"` test shared by
    /// `set_leverage` and `add_isolated_margin`. `Ok(None)` = success; `Ok(Some(msg))` = failure text;
    /// `Err` = Python raises (AttributeError on a truthy non-dict body).
    fn write_failure(outcome: &ExchangeOutcome) -> Result<Option<String>, VenueError> {
        match outcome {
            ExchangeOutcome::Err(e) => Ok(Some(e.clone())),
            ExchangeOutcome::Unresolved => Ok(Some("unresolved".to_string())),
            ExchangeOutcome::Body(b) => {
                let st = py_get_from(py_or_empty(Some(b)), "status")?;
                if st.is_some_and(|s| s.as_str() == Some("ok")) {
                    Ok(None)
                } else if py_truthy(b) {
                    Ok(Some(py_str(b)))
                } else {
                    Ok(Some("unresolved".to_string()))
                }
            }
        }
    }

    /// Sign `action` and POST it (shared by `set_leverage` / `add_isolated_margin`). Python evaluates
    /// `self.account.nonces` first, so a missing signer raises AttributeError before anything is sent.
    async fn sign_and_post(&self, action: &Action) -> Result<ExchangeOutcome, VenueError> {
        let payload = self.sign_action(action)?;
        Ok(self.post_exchange(payload).await)
    }
}

#[async_trait(?Send)]
impl Venue for HlVenue {
    fn id(&self) -> VenueId {
        self.id
    }
    fn name(&self) -> &str {
        &self.conf.label
    }
    fn kind(&self) -> VenueKind {
        VenueKind::Hl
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
        self.market.borrow().as_ref().map(|m| m.size_decimals).unwrap_or(0)
    }
    fn min_base(&self) -> f64 {
        self.market.borrow().as_ref().map(|m| m.min_base).unwrap_or(0.0)
    }
    fn min_quote(&self) -> f64 {
        HL_MIN_QUOTE
    }
    fn book(&self) -> SharedBook {
        Rc::clone(&self.book)
    }

    /// venue-hl.md §3.4. Log `[%s] %s asset_id=%d szDecimals=%d maxLev=%sx %s` (trailing space quirk).
    async fn load_market(&self) -> Result<(), VenueError> {
        let name = self.name().to_string();
        let hl_dex = self.conf.hl_dex.clone();
        let symbol = self.conf.symbol.clone();
        let dexs = self.info(json!({"type": "perpDexs"})).await?;
        let mut names_: Vec<Value> = Vec::new();
        for d in py_iter(&dexs)? {
            // (d or {}).get("name", "")
            let n = match py_get_from(py_or_empty(Some(&d)), "name")? {
                Some(v) => v.clone(),
                None => Value::String(String::new()),
            };
            names_.push(n);
        }
        let dex_index = match names_.iter().position(|n| n.as_str() == Some(hl_dex.as_str())) {
            Some(i) => i as i64,
            None => {
                let avail: Vec<Value> = names_.iter().filter(|n| py_truthy(n)).take(20).cloned().collect();
                return Err(VenueError::runtime(format!(
                    "[{}] dex '{}' not found on Hyperliquid (available: {}...)",
                    name,
                    hl_dex,
                    py_repr(&Value::Array(avail))
                )));
            }
        };
        let meta = self.info(json!({"type": "meta", "dex": hl_dex})).await?;
        let want = format!("{}:{}", hl_dex, symbol);
        let universe = py_key(&meta, "universe")?;
        for (idx, a) in py_iter(universe)?.iter().enumerate() {
            let a_name = py_key(a, "name")?;
            let matches = a_name.as_str().is_some_and(|n| n == want || n == symbol);
            if !matches {
                continue;
            }
            if py_get(a, "isDelisted")?.is_some_and(py_truthy) {
                return Err(VenueError::runtime(format!("[{}] {} is delisted", name, py_str(a_name))));
            }
            let coin = py_str(a_name);
            let asset_id = 110000 + (dex_index - 1) * 10000 + idx as i64;
            let sd = py_int(py_key(a, "szDecimals")?)?;
            let size_decimals = u32::try_from(sd).map_err(|_| VenueError::new("ValueError", format!("negative szDecimals {sd}")))?;
            let min_base = pyfmt::pow10_neg(size_decimals as i32);
            let raw_lev = py_get(a, "maxLeverage")?;
            let max_leverage = match raw_lev {
                Some(v) if py_truthy(v) => py_int(v)?,
                _ => 0,
            };
            let only_iso = py_get(a, "onlyIsolated")?.is_some_and(py_truthy);
            let has_fee_fields = a.get("growthMode").is_some() || a.get("deployerFeeScale").is_some();
            let live_fee = if hl_dex == "xyz" || has_fee_fields {
                Some(parse_asset_live_fee(a))
            } else {
                None
            };
            *self.market.borrow_mut() = Some(HlMarket {
                coin: coin.clone(),
                asset_id,
                size_decimals,
                min_base,
                max_leverage,
                live_fee,
            });
            // PY-QUIRK: venue-hl §3.4 — trailing space when not isolated-only; maxLev prints the raw value.
            crate::log_info!(
                names::HL,
                "[%s] %s asset_id=%d szDecimals=%d maxLev=%sx %s",
                name.as_str(),
                coin.as_str(),
                asset_id,
                size_decimals,
                PyArg::Repr(py_str_opt(raw_lev)),
                if only_iso { "isolated-only" } else { "" }
            );
            return Ok(());
        }
        Err(VenueError::runtime(format!("[{}] {} not found", name, want)))
    }

    async fn fetch_live_taker_fee_bps(&self) -> Result<Option<f64>, VenueError> {
        if let Some(f) = self.market.borrow().as_ref().and_then(|m| m.live_fee) {
            return Ok(Some(f.effective_taker_fee_bps));
        }
        if self.conf.hl_dex == "xyz" {
            let meta = self
                .info(json!({"type": "meta", "dex": self.conf.hl_dex}))
                .await?;
            if let Some(f) = live_fee_from_meta(&meta, &self.conf.hl_dex, &self.conf.symbol) {
                return Ok(Some(f.effective_taker_fee_bps));
            }
        }
        Ok(None)
    }

    /// venue-hl.md §3.5 (LIVE only): HLAccount from conf creds + NonceAllocator from NONCE_SLOTS/NONCE_SLOT;
    /// log `[%s] %s` (describe()).
    fn init_signer(&self) -> Result<(), VenueError> {
        let creds = match &self.conf.hl_creds {
            Some(c) if c.complete() => c.clone(),
            _ => return Err(VenueError::new("AssertionError", format!("[{}] missing credentials", self.name()))),
        };
        let pk = creds.private_key.as_deref().unwrap_or("");
        // NonceAllocator reads the process environment (systemd EnvironmentFile slot-TKN.env), never .env.
        let slots = std::env::var("NONCE_SLOTS").ok();
        let slot = std::env::var("NONCE_SLOT").ok();
        let nonces = NonceAllocator::new(slots.as_deref(), slot.as_deref())?;
        let acct = HlAccount::new(pk, creds.account_address.as_deref(), &self.api_url, nonces)?;
        let desc = acct.describe();
        *self.account.borrow_mut() = Some(acct);
        crate::log_info!(names::HL, "[%s] %s", self.name(), desc);
        Ok(())
    }

    /// venue-hl.md §7.1.
    async fn verify_identity(&self) -> Result<(), VenueError> {
        let (signer, acct) = {
            let a = self.account.borrow();
            let a = a.as_ref().ok_or_else(|| no_account_err("wallet"))?;
            (a.wallet.address_lower(), a.query_address.clone())
        };
        if signer == acct {
            crate::log_warning!(
                names::HL,
                "[%s] signing with the MAIN wallet key — an API (agent) key is strongly recommended",
                self.name()
            );
            return Ok(());
        }
        let role = self.info(json!({"type": "userRole", "user": signer})).await?;
        let data = py_get_from(py_or_empty(Some(&role)), "data")?;
        let owner = match py_get_from(py_or_empty(data), "user")? {
            None => String::new(),
            Some(v) => py_str(v),
        }
        .to_lowercase();
        let role_ok = py_get_from(py_or_empty(Some(&role)), "role")?.is_some_and(|r| r.as_str() == Some("agent"));
        if !role_ok || owner != acct {
            return Err(VenueError::runtime(format!(
                "[{}] signer {} is not an API agent of {} (userRole={}) — fix HL_ACCOUNT_ADDRESS / HL_PRIVATE_KEY",
                self.name(),
                signer,
                acct,
                py_str(&role)
            )));
        }
        Ok(())
    }

    /// venue-hl.md §7.2 (read-back via activeAssetData; `leverage set: %dx isolated` is parsed by tools).
    async fn set_leverage(&self, lev: u32) -> Result<(), VenueError> {
        let action = Action::UpdateLeverage { asset: self.asset_id(), is_cross: false, leverage: i64::from(lev) };
        let outcome = self.sign_and_post(&action).await?;
        if let Some(msg) = Self::write_failure(&outcome)? {
            // PY-QUIRK: venue-hl §7.2 — case-sensitive substrings on str(err or body or "unresolved").
            if msg.contains("sufficient margin") && msg.contains("decrease leverage") {
                self.leverage_pending.set(Some(lev));
                crate::log_warning!(
                    names::HL,
                    "[%s] leverage %dx not applied yet (open position holds its margin) — will retry when flat",
                    self.name(),
                    lev
                );
                return Ok(());
            }
            return Err(VenueError::runtime(format!("[{}] updateLeverage failed: {}", self.name(), msg)));
        }
        // PY-QUIRK: venue-hl §12.12 — pending is cleared before the read-back; a read-back error then
        // propagates with the flag cleared (no further retry).
        self.leverage_pending.set(None);
        let user = self.account.borrow().as_ref().map(|a| a.query_address.clone());
        let st = self.info(json!({"type": "activeAssetData", "user": user, "coin": self.coin()})).await?;
        let lev_v = py_get_from(py_or_empty(Some(&st)), "leverage")?;
        let lev_d = py_or_empty(lev_v);
        let lev_repr = match lev_d {
            Some(v) => py_str(v),
            None => "{}".to_string(),
        };
        if py_get_from(lev_d, "type")?.is_none_or(|t| t.as_str() != Some("isolated")) {
            return Err(VenueError::runtime(format!("[{}] leverage read-back mismatch: {}", self.name(), lev_repr)));
        }
        let value = py_get_from(lev_d, "value")?;
        let got = match value {
            None => -1,
            Some(v) => py_int(v)?,
        };
        if got != i64::from(lev) {
            self.leverage_pending.set(Some(lev));
            crate::log_warning!(
                names::HL,
                "[%s] leverage %dx not applied yet (open position at %sx) — will retry when flat",
                self.name(),
                lev,
                PyArg::Repr(py_str_opt(value))
            );
            return Ok(());
        }
        crate::log_info!(names::HL, "[%s] leverage set: %dx isolated", self.name(), lev);
        Ok(())
    }
    fn leverage_pending(&self) -> Option<u32> {
        self.leverage_pending.get()
    }
    /// `[book-entropy]` = `feeds::hl::HlBookFeed(name, ws_url, coin, book, notify, use_bbo).run(feed_stop)`.
    /// `live` is ignored.
    fn start_tasks(&self, feed_stop: Rc<Event>, notify: NotifyFn, live: bool) -> Vec<NamedTask> {
        let _ = live;
        let feed = HlBookFeed::new(
            self.id,
            self.name(),
            &self.ws_url,
            &self.coin(),
            Rc::clone(&self.book),
            notify,
            self.use_bbo,
            crate::feeds::default_connector(),
        );
        vec![sync::spawn_named(&format!("book-{}", self.id.key()), feed.run(feed_stop))]
    }
    /// `account is not None`.
    fn ready_to_trade(&self) -> bool {
        self.account.borrow().is_some()
    }
    /// venue-hl.md §4 (`px <= 0` returned unchanged; `pyfmt::hl_price_decimals` + `pyfmt::px_round_grid`).
    fn px_round(&self, px: f64, round_up: bool) -> f64 {
        if px <= 0.0 {
            return px;
        }
        let dec = pyfmt::hl_price_decimals(px, self.size_decimals());
        // `math.ceil(..)` returns a Python int, so `0 / f` is +0.0: a tiny px (px*f < 1e-9) rounds up to
        // +0.0 in Python, while f64 `ceil` of a tiny negative gives -0.0. `+ 0.0` maps -0.0 to +0.0 only.
        pyfmt::px_round_grid(px, dec, round_up) + 0.0
    }
    /// venue-hl.md §6.1: assert signer & asset; sign (error -> `signing failed: {e!r}`); one POST; parse or
    /// poll by cloid. reduce_only IS used (CH-1).
    async fn send_taker(&self, is_buy: bool, qty: f64, limit_px: f64, reduce_only: bool) -> Result<SendResult, VenueError> {
        // `assert self.account is not None and self.asset_id >= 0`. SHADOW: there is never a signer, so this
        // is where a (never forwarded) shadow send would stop — before any cloid, nonce or HTTP request.
        if !self.has_signer() || self.asset_id() < 0 {
            return Err(VenueError::new("AssertionError", ""));
        }
        let built = self.wire(is_buy, qty, limit_px, reduce_only).and_then(|(w, c)| Ok((self.signed(vec![w])?, c)));
        let (payload, cloid) = match built {
            Ok(x) => x,
            Err(e) => return Ok(SendResult::send_failed(format!("signing failed: {}", exc_repr(&e)))),
        };
        match self.post_exchange(payload).await {
            ExchangeOutcome::Err(err) => Ok(SendResult::send_failed(err)),
            ExchangeOutcome::Body(body) => {
                let res = Self::parse(&body)?;
                if !res.unresolved {
                    return Ok(res);
                }
                self.poll_cloid(cloid).await
            }
            ExchangeOutcome::Unresolved => self.poll_cloid(cloid).await,
        }
    }
    /// venue-hl.md §8.5.
    async fn fetch_position(&self) -> Result<f64, VenueError> {
        if self.query_address().is_none() {
            return Err(VenueError::new("AssertionError", ""));
        }
        let coin = self.coin();
        let st = self.clearinghouse_state(&self.conf.hl_dex).await?;
        let aps = py_get(&st, "assetPositions")?;
        let aps = match aps {
            Some(v) if py_truthy(v) => py_iter(v)?,
            _ => Vec::new(),
        };
        for ap in &aps {
            let pos = py_or_empty(py_get(ap, "position")?);
            if py_get_from(pos, "coin")?.is_some_and(|c| c.as_str() == Some(coin.as_str())) {
                return py_float_or(py_get_from(pos, "szi")?, 0.0);
            }
        }
        Ok(0.0)
    }
    /// venue-hl.md §8.3 (uses `risk::hl_leg`).
    async fn fetch_margin(&self) -> Result<Option<MarginSnap>, VenueError> {
        let addr = match self.query_address() {
            Some(a) => a,
            None => return Ok(None),
        };
        let coin = self.coin();
        let symbol = self.conf.symbol.clone();
        let st = self.info(json!({"type": "clearinghouseState", "user": addr, "dex": self.conf.hl_dex})).await?;
        // next((ap.get("position") or {} for ap in st.get("assetPositions") or [] if (...).get("coin") == coin), None)
        let mut pos: Option<Value> = None;
        let aps = match py_get(&st, "assetPositions")? {
            Some(v) if py_truthy(v) => py_iter(v)?,
            _ => Vec::new(),
        };
        for ap in &aps {
            let p = py_or_empty(py_get(ap, "position")?);
            if py_get_from(p, "coin")?.is_some_and(|c| c.as_str() == Some(coin.as_str())) {
                pos = Some(p.cloned().unwrap_or_else(|| json!({})));
                break;
            }
        }
        let ml = self.max_leverage();
        let mmr = if ml != 0 { 1.0 / ((2 * ml) as f64) } else { 0.0 };
        let leg = match &pos {
            Some(p) if py_truthy(p) && py_float_or(py_get(p, "szi")?, 0.0)? != 0.0 => crate::risk::hl_leg(p, &symbol, None),
            _ => Leg::flat("hl", &symbol, mmr, 0.0),
        };
        let spot = self.info(json!({"type": "spotClearinghouseState", "user": addr})).await?;
        let bals = match py_get(&spot, "balances")? {
            Some(v) if py_truthy(v) => py_iter(v)?,
            _ => Vec::new(),
        };
        let mut usdc: Vec<&Value> = Vec::new();
        for b in &bals {
            if py_get(b, "coin")?.is_some_and(|c| c.as_str() == Some("USDC")) {
                usdc.push(b);
            }
        }
        // `sum(float(b.get("total") or 0) for b in usdc)`: CPython 3.12 compensated float sum.
        let mut eqs = Vec::with_capacity(usdc.len());
        for b in &usdc {
            eqs.push(py_float_or(py_get(b, "total")?, 0.0)?);
        }
        let eq = crate::pyfmt::py_sum(eqs);
        let mut holds = Vec::with_capacity(usdc.len());
        for b in &usdc {
            holds.push(py_float_or(py_get(b, "hold")?, 0.0)?);
        }
        let hold = crate::pyfmt::py_sum(holds);
        let ms = py_or_empty(py_get(&st, "marginSummary")?);
        let used = py_float_or(py_get_from(ms, "totalMarginUsed")?, 0.0)?;
        let free = py_max(0.0, eq - py_max(hold, used));
        Ok(Some(MarginSnap { leg, free, equity: eq, ts: crate::clock::now() }))
    }
    /// venue-hl.md §8.2 (portfolio "day" last point, free None; clearinghouse fallback).
    async fn fetch_equity(&self) -> Result<Option<(f64, Option<f64>)>, VenueError> {
        let addr = match self.query_address() {
            Some(a) => a,
            None => return Ok(None),
        };
        let core = self.include_core_equity.get();
        if core {
            let res: Result<Option<f64>, VenueError> = async {
                let p = self.info(json!({"type": "portfolio", "user": addr})).await?;
                for item in py_iter(&p)? {
                    let (period, d) = py_unpack2(&item)?;
                    if period.as_str() == Some("day") {
                        let hist = py_or_empty(py_get(&d, "accountValueHistory")?);
                        if let Some(h) = hist {
                            let last = py_index(h, -1)?;
                            let v = py_index(&last, 1)?;
                            return Ok(Some(py_float(&v)?));
                        }
                    }
                }
                Ok(None)
            }
            .await;
            match res {
                Ok(Some(eq)) => return Ok(Some((eq, None))), // PY-QUIRK: venue-hl §12.11 free = None
                Ok(None) => {}
                Err(e) => {
                    crate::log_debug!(names::HL, "[%s] portfolio fetch failed, falling back: %r", self.name(), PyArg::Repr(e.py_repr()));
                }
            }
        }
        let mut dexs = vec![self.conf.hl_dex.clone()];
        if core {
            dexs.push(String::new());
        }
        let mut eq = 0.0;
        let mut fr = 0.0;
        for dex in &dexs {
            let st = self.info(json!({"type": "clearinghouseState", "user": addr, "dex": dex})).await?;
            let ms = py_or_empty(py_get(&st, "marginSummary")?);
            eq += py_float_or(py_get_from(ms, "accountValue")?, 0.0)?;
            fr += py_float_or(py_get(&st, "withdrawable")?, 0.0)?;
        }
        Ok(Some((eq, Some(fr))))
    }
    /// venue-hl.md §8.4: `ntli = int(round(usd*1e6))`, `isBuy: true`, raise on anything but ok.
    async fn add_isolated_margin(&self, usd: f64) -> Result<(), VenueError> {
        let action = Action::UpdateIsolatedMargin { asset: self.asset_id(), is_buy: true, ntli: pyfmt::py_round_int(usd * 1e6) };
        let outcome = self.sign_and_post(&action).await?;
        if let Some(msg) = Self::write_failure(&outcome)? {
            // PY-QUIRK: venue-hl §12.13 — an unresolved outcome raises although the margin may have moved.
            return Err(VenueError::runtime(format!("[{}] updateIsolatedMargin failed: {}", self.name(), msg)));
        }
        crate::log_warning!(names::HL, "[%s] isolated margin +$%.2f on %s", self.name(), usd, self.coin());
        Ok(())
    }
    /// engine.py:1102-1110 HL part: clearinghouseState(io) `entryPx` of `coin` when `szi != 0`.
    async fn entry_px(&self) -> Result<Option<f64>, VenueError> {
        let coin = self.coin();
        let st = self.clearinghouse_state(&self.conf.hl_dex).await?;
        let aps = match py_get(&st, "assetPositions")? {
            Some(v) if py_truthy(v) => py_iter(v)?,
            _ => Vec::new(),
        };
        for ap in &aps {
            let pos = py_or_empty(py_get(ap, "position")?);
            if py_get_from(pos, "coin")?.is_some_and(|c| c.as_str() == Some(coin.as_str()))
                && py_float_or(py_get_from(pos, "szi")?, 0.0)? != 0.0
            {
                // float(pos.get("entryPx") or 0) or None
                let px = py_float_or(py_get_from(pos, "entryPx")?, 0.0)?;
                return Ok(pyfmt::truthy(Some(px)));
            }
        }
        Ok(None)
    }
    fn late_settlement(&self, coi: i64) -> Option<TerminalInfo> {
        let _ = coi;
        None
    }
    /// `/info {"type":"exchangeStatus"}`; DEBUG `[%s] keepalive ping failed: %r`.
    async fn warm_http(&self) {
        if let Err(e) = self.info(json!({"type": "exchangeStatus"})).await {
            crate::log_debug!(names::HL, "[%s] keepalive ping failed: %r", self.name(), PyArg::Repr(e.py_repr()));
        }
    }
    async fn close(&self) {}
}

// =============================================================================================
// Helpers: HTTP error mapping, text slicing
// =============================================================================================

/// aiohttp exception classes for a reqwest failure (only the class/prefix is load-bearing).
fn map_reqwest_err(e: reqwest::Error) -> VenueError {
    if e.is_timeout() {
        VenueError::timeout()
    } else if e.is_connect() {
        VenueError::new("ClientConnectorError", e.to_string())
    } else if e.is_body() || e.is_decode() {
        VenueError::new("ClientPayloadError", e.to_string())
    } else {
        VenueError::new("ClientError", e.to_string())
    }
}

/// aiohttp `json()` content-type check: `re.match(r"^application/(?:[\w.+-]+?\+)?json", mimetype)`
/// (a PREFIX match: `application/jsonx` passes too).
fn is_json_mimetype(m: &str) -> bool {
    let rest = match m.strip_prefix("application/") {
        Some(r) => r,
        None => return false,
    };
    if rest.starts_with("json") {
        return true;
    }
    let is_w = |c: char| c.is_alphanumeric() || c == '_' || c == '.' || c == '+' || c == '-';
    for (i, c) in rest.char_indices() {
        if !is_w(c) {
            return false;
        }
        if c == '+' && i > 0 && rest[i + 1..].starts_with("json") {
            return true;
        }
    }
    false
}

/// Python `bytes.strip()`: ASCII whitespace INCLUDING `\x0b` (vertical tab), which
/// `u8::is_ascii_whitespace` leaves out.
fn trim_ascii_ws(b: &[u8]) -> &[u8] {
    let ws = |c: &u8| matches!(*c, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c);
    let start = b.iter().position(|c| !ws(c)).unwrap_or(b.len());
    let end = b.iter().rposition(|c| !ws(c)).map_or(start, |i| i + 1);
    &b[start..end.max(start)]
}

/// Python `text[:n]` (code points).
pub fn take_chars(s: &str, n: usize) -> String {
    s.chars().take(n).collect()
}

/// `AttributeError("'NoneType' object has no attribute '<attr>'")` for `self.account.<attr>` without a signer.
fn no_account_err(attr: &str) -> VenueError {
    VenueError::new("AttributeError", format!("'NoneType' object has no attribute '{attr}'"))
}

/// Python `repr(e)` of a venue exception: multi-argument exceptions (msg already `('a', x)`) render as
/// `Class('a', x)`; single-argument ones as `Class('msg')`.
fn exc_repr(e: &VenueError) -> String {
    if e.msg.starts_with('(') && e.msg.ends_with(')') && e.class == "ValueError" {
        format!("{}{}", e.class, e.msg)
    } else {
        e.py_repr()
    }
}

/// Python `max(a, b)`: returns `a` unless `b > a` (NaN / signed-zero order kept).
fn py_max(a: f64, b: f64) -> f64 {
    if b > a {
        b
    } else {
        a
    }
}

// =============================================================================================
// Python semantics on decoded JSON
// =============================================================================================

/// Python type name of a decoded JSON value.
pub fn py_type(v: &Value) -> &'static str {
    match v {
        Value::Null => "NoneType",
        Value::Bool(_) => "bool",
        Value::Number(n) => {
            if n.is_i64() || n.is_u64() {
                "int"
            } else {
                "float"
            }
        }
        Value::String(_) => "str",
        Value::Array(_) => "list",
        Value::Object(_) => "dict",
    }
}

/// Python truthiness.
pub fn py_truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().is_some_and(|f| f != 0.0) || n.as_i64().is_some_and(|i| i != 0) || n.as_u64().is_some_and(|u| u != 0),
        Value::String(s) => !s.is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Object(m) => !m.is_empty(),
    }
}

/// Python `repr()` of a decoded JSON value (dict/list reprs with single quotes, True/False/None).
pub fn py_repr(v: &Value) -> String {
    match v {
        Value::Null => "None".to_string(),
        Value::Bool(b) => if *b { "True" } else { "False" }.to_string(),
        Value::Number(n) => {
            if n.is_i64() || n.is_u64() {
                n.to_string()
            } else {
                pyfmt::repr_f64(n.as_f64().unwrap_or(f64::NAN))
            }
        }
        Value::String(s) => pyfmt::repr_str(s),
        Value::Array(a) => format!("[{}]", a.iter().map(py_repr).collect::<Vec<_>>().join(", ")),
        Value::Object(m) => format!(
            "{{{}}}",
            m.iter().map(|(k, x)| format!("{}: {}", pyfmt::repr_str(k), py_repr(x))).collect::<Vec<_>>().join(", ")
        ),
    }
}

/// Python `str()` of a decoded JSON value (a str is itself; everything else is its repr).
pub fn py_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => py_repr(other),
    }
}

/// `str(x)` where `x` is the result of `d.get(k)` (missing -> `None`).
fn py_str_opt(v: Option<&Value>) -> String {
    match v {
        Some(x) => py_str(x),
        None => "None".to_string(),
    }
}

/// `v.get(key)` — AttributeError unless `v` is a dict. `Some(Null)` = present JSON null.
fn py_get<'a>(v: &'a Value, key: &str) -> Result<Option<&'a Value>, VenueError> {
    match v {
        Value::Object(m) => Ok(m.get(key)),
        other => Err(VenueError::new("AttributeError", format!("'{}' object has no attribute 'get'", py_type(other)))),
    }
}

/// `(x or {})`: `None` stands for the empty dict.
fn py_or_empty(v: Option<&Value>) -> Option<&Value> {
    v.filter(|x| py_truthy(x))
}

/// `(x or {}).get(key)`.
fn py_get_from<'a>(v: Option<&'a Value>, key: &str) -> Result<Option<&'a Value>, VenueError> {
    match v {
        None => Ok(None),
        Some(x) => py_get(x, key),
    }
}

/// `v[key]` with Python errors (KeyError / TypeError).
fn py_key<'a>(v: &'a Value, key: &str) -> Result<&'a Value, VenueError> {
    match v {
        Value::Object(m) => m.get(key).ok_or_else(|| VenueError::new("KeyError", pyfmt::repr_str(key))),
        Value::String(_) => Err(VenueError::new("TypeError", "string indices must be integers, not 'str'")),
        Value::Array(_) => Err(VenueError::new("TypeError", "list indices must be integers or slices, not str")),
        other => Err(VenueError::new("TypeError", format!("'{}' object is not subscriptable", py_type(other)))),
    }
}

/// `v[i]` (negative indices allowed) with Python errors; a str yields a 1-char str.
fn py_index(v: &Value, i: i64) -> Result<Value, VenueError> {
    fn norm(i: i64, len: usize) -> Option<usize> {
        let j = if i < 0 { i + len as i64 } else { i };
        if j >= 0 && (j as usize) < len {
            Some(j as usize)
        } else {
            None
        }
    }
    match v {
        Value::Array(a) => norm(i, a.len()).map(|j| a[j].clone()).ok_or_else(|| VenueError::new("IndexError", "list index out of range")),
        Value::String(s) => {
            let chars: Vec<char> = s.chars().collect();
            norm(i, chars.len())
                .map(|j| Value::String(chars[j].to_string()))
                .ok_or_else(|| VenueError::new("IndexError", "string index out of range"))
        }
        Value::Object(_) => Err(VenueError::new("KeyError", i.to_string())),
        other => Err(VenueError::new("TypeError", format!("'{}' object is not subscriptable", py_type(other)))),
    }
}

/// `item in v` for a str item (dict: key; str: substring; list: element equality); TypeError otherwise.
fn py_contains(v: &Value, item: &str) -> Result<bool, VenueError> {
    match v {
        Value::Object(m) => Ok(m.contains_key(item)),
        Value::String(s) => Ok(s.contains(item)),
        Value::Array(a) => Ok(a.iter().any(|x| x.as_str() == Some(item))),
        other => Err(VenueError::new("TypeError", format!("argument of type '{}' is not iterable", py_type(other)))),
    }
}

/// `for x in v` (dict -> keys, str -> chars).
fn py_iter(v: &Value) -> Result<Vec<Value>, VenueError> {
    match v {
        Value::Array(a) => Ok(a.clone()),
        Value::Object(m) => Ok(m.keys().map(|k| Value::String(k.clone())).collect()),
        Value::String(s) => Ok(s.chars().map(|c| Value::String(c.to_string())).collect()),
        other => Err(VenueError::new("TypeError", format!("'{}' object is not iterable", py_type(other)))),
    }
}

/// `a, b = v`.
fn py_unpack2(v: &Value) -> Result<(Value, Value), VenueError> {
    let items = py_iter(v).map_err(|_| VenueError::new("TypeError", format!("cannot unpack non-iterable {} object", py_type(v))))?;
    match items.len() {
        2 => Ok((items[0].clone(), items[1].clone())),
        n if n < 2 => Err(VenueError::new("ValueError", format!("not enough values to unpack (expected 2, got {n})"))),
        _ => Err(VenueError::new("ValueError", "too many values to unpack (expected 2)")),
    }
}

/// Python `float(v)`.
fn py_float(v: &Value) -> Result<f64, VenueError> {
    match v {
        Value::Number(n) => Ok(n.as_f64().unwrap_or(f64::NAN)),
        Value::Bool(b) => Ok(if *b { 1.0 } else { 0.0 }),
        Value::String(s) => pyfmt::py_float_parse(s)
            .ok_or_else(|| VenueError::new("ValueError", format!("could not convert string to float: {}", pyfmt::repr_str(s)))),
        other => Err(VenueError::new(
            "TypeError",
            format!("float() argument must be a string or a real number, not '{}'", py_type(other)),
        )),
    }
}

/// Python `float(x or default)` where `x` came from `.get()`.
fn py_float_or(v: Option<&Value>, default: f64) -> Result<f64, VenueError> {
    match v {
        Some(x) if py_truthy(x) => py_float(x),
        _ => Ok(default),
    }
}

/// Python `int(v)`.
fn py_int(v: &Value) -> Result<i64, VenueError> {
    match v {
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(i)
            } else if let Some(u) = n.as_u64() {
                i64::try_from(u).map_err(|_| VenueError::new("OverflowError", "int too large"))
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
        Value::Bool(b) => Ok(i64::from(*b)),
        Value::String(s) => pyfmt::py_int_parse(s)
            .ok_or_else(|| VenueError::new("ValueError", format!("invalid literal for int() with base 10: {}", pyfmt::repr_str(s)))),
        other => Err(VenueError::new(
            "TypeError",
            format!("int() argument must be a string, a bytes-like object or a real number, not '{}'", py_type(other)),
        )),
    }
}
