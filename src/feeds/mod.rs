//! [C] Public market-data websocket feeds (`entropy_arb/feeds.py`) + the shared websocket transport.
//!
//! Spec: book-quote.md §3 (common runtime: websockets 17.1 params, clean-close-silent, backoff 1->30 s
//! reset by every frame, notify semantics), §3.1 `_chan_id`, §3.4 log lines, §4 concurrency, H6/H10/H11;
//! venue-lighter.md §6 and §3.6 (the Lighter ACCOUNT feed in `venue::lighter_account` uses the same
//! transport). Logger name `feeds`.
//!
//! Transport parameters (websockets.connect in Python): `max_size=2**23`, `open_timeout=10` (TCP+TLS+WS
//! handshake), `ping_interval=15`, `ping_timeout=15` (protocol pings; a missing pong closes the
//! connection as an ERROR), default close timeout 10 s, permessage-deflate offered by default
//! (tungstenite: not available; accepted deviation, payloads are small).
//!
//! The transport is a trait so tests can inject a fake server (Python tests monkeypatch `ws_connect`).

pub mod hl;
pub mod hl_hub;
pub mod lighter;

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use std::rc::Rc;
use std::time::Duration;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::Message;

/// websockets `max_size=2**23`.
pub const WS_MAX_SIZE: usize = 1 << 23;
/// websockets `open_timeout=10`.
pub const WS_OPEN_TIMEOUT_SEC: f64 = 10.0;
/// websockets `ping_interval=15`.
pub const WS_PING_INTERVAL_SEC: f64 = 15.0;
/// websockets `ping_timeout=15`.
pub const WS_PING_TIMEOUT_SEC: f64 = 15.0;
/// websockets 17.1 default `User-Agent` on Python 3.12.
pub const WS_USER_AGENT: &str = "Python/3.12 websockets/17.1";
/// websockets default `close_timeout=10`.
pub const WS_CLOSE_TIMEOUT_SEC: f64 = 10.0;

/// A feed-level error; `Display` is what Python prints with `%s` in `ws error: %s — reconnect in %.0fs`
/// (library text differs from Python; tools match only up to `ws error: `).
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[error("{0}")]
pub struct FeedError(pub String);

/// What one receive produced.
#[derive(Debug, Clone, PartialEq)]
pub enum WsRecv {
    /// A text (or UTF-8 binary) frame.
    Text(String),
    /// Server closed cleanly (Python `ConnectionClosedOK`: the `async for` just ends, NO warning logged).
    ClosedOk,
}

/// One open websocket connection (protocol ping/pong keep-alive is the transport's job).
#[async_trait(?Send)]
pub trait WsTransport {
    /// `await ws.send(text)`.
    async fn send(&mut self, text: String) -> Result<(), FeedError>;
    /// Next data frame. `Err` = abnormal close / protocol error / ping timeout (Python raises).
    /// Cancel-safe (the account feed wraps it in a 1 s timeout, venue-lighter.md §3.6).
    async fn recv(&mut self) -> Result<WsRecv, FeedError>;
    /// Close politely (HL `_pinger` failure path calls `ws.close()`).
    async fn close(&mut self);
}

/// `websockets.connect(url, max_size=2**23, open_timeout=10, ping_interval=15, ping_timeout=15)`.
#[async_trait(?Send)]
pub trait WsConnector {
    async fn connect(&self, url: &str) -> Result<Box<dyn WsTransport>, FeedError>;
}

/// The production connector: tokio-tungstenite over rustls (webpki roots), protocol pings every 15 s and
/// a 15 s pong deadline handled inside the transport.
#[derive(Debug, Default, Clone)]
pub struct TungsteniteConnector;

/// Keepalive / close timings of a [`TungsteniteTransport`] (websockets `ping_interval`, `ping_timeout`,
/// `close_timeout`). Production = [`WsTiming::default`] (15 / 15 / 10 s); tests shrink them.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WsTiming {
    pub ping_interval: Duration,
    pub ping_timeout: Duration,
    pub close_timeout: Duration,
}

impl Default for WsTiming {
    fn default() -> Self {
        WsTiming {
            ping_interval: Duration::from_secs_f64(WS_PING_INTERVAL_SEC),
            ping_timeout: Duration::from_secs_f64(WS_PING_TIMEOUT_SEC),
            close_timeout: Duration::from_secs_f64(WS_CLOSE_TIMEOUT_SEC),
        }
    }
}

/// `TungsteniteConnector.connect` with explicit keepalive/close timings (tests).
pub async fn connect_with_timing(url: &str, timing: WsTiming) -> Result<Box<dyn WsTransport>, FeedError> {
    // Idempotent: main installs the ring provider first; this keeps tests/tools working too.
    let _ = rustls::crypto::ring::default_provider().install_default();
    let cfg = WebSocketConfig::default().max_message_size(Some(WS_MAX_SIZE)).max_frame_size(Some(WS_MAX_SIZE));
    // websockets sends `User-Agent: Python/3.12 websockets/17.1` (deploy/tkn/requirements-pinned.txt);
    // tungstenite sends none. Same header as the Python bot (some edges treat a missing UA differently).
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let mut req = url.into_client_request().map_err(|e| FeedError(e.to_string()))?;
    req.headers_mut().insert(
        tokio_tungstenite::tungstenite::http::header::USER_AGENT,
        tokio_tungstenite::tungstenite::http::HeaderValue::from_static(WS_USER_AGENT),
    );
    // asyncio sets TCP_NODELAY on every TCP transport -> disable_nagle = true.
    let fut = tokio_tungstenite::connect_async_with_config(req, Some(cfg), true);
    match tokio::time::timeout(Duration::from_secs_f64(WS_OPEN_TIMEOUT_SEC), fut).await {
        Err(_) => Err(FeedError("timed out during opening handshake".to_string())),
        Ok(Err(e)) => Err(FeedError(e.to_string())),
        Ok(Ok((ws, _resp))) => Ok(Box::new(TungsteniteTransport::new(ws, timing))),
    }
}

#[async_trait(?Send)]
impl WsConnector for TungsteniteConnector {
    async fn connect(&self, url: &str) -> Result<Box<dyn WsTransport>, FeedError> {
        connect_with_timing(url, WsTiming::default()).await
    }
}

type WsStream = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// `str(ConnectionClosedError)` for a read failure. A TCP connection lost without a close frame (EOF,
/// reset, any socket error) is websockets' `connection_lost` -> "no close frame received or sent" (the OS
/// error is only the chained cause). Other tungstenite errors keep their own text (DESIGN §13).
fn tcp_loss_text(e: tokio_tungstenite::tungstenite::Error) -> String {
    use tokio_tungstenite::tungstenite::error::{Error as E, ProtocolError};
    match e {
        E::Io(_) | E::ConnectionClosed | E::AlreadyClosed | E::Protocol(ProtocolError::ResetWithoutClosingHandshake) => {
            "no close frame received or sent".to_string()
        }
        other => other.to_string(),
    }
}

/// websockets `CloseCode` explanations (`websockets.frames.CLOSE_CODE_EXPLANATIONS`).
fn close_code_explanation(code: u16) -> &'static str {
    match code {
        1000 => "OK",
        1001 => "going away",
        1002 => "protocol error",
        1003 => "unsupported data",
        1005 => "no status received [internal]",
        1006 => "connection closed abnormally [internal]",
        1007 => "invalid frame payload data",
        1008 => "policy violation",
        1009 => "message too big",
        1010 => "mandatory extension",
        1011 => "internal error",
        1012 => "service restart",
        1013 => "try again later",
        1014 => "bad gateway",
        1015 => "TLS handshake failure [internal]",
        3000..=3999 => "registered",
        4000..=4999 => "private use",
        _ => "unknown",
    }
}

/// websockets `Close.__str__`: `"{code} ({explanation})"` + `" {reason}"` when there is a reason.
fn close_text(code: u16, reason: &str) -> String {
    if reason.is_empty() {
        format!("{} ({})", code, close_code_explanation(code))
    } else {
        format!("{} ({}) {}", code, close_code_explanation(code), reason)
    }
}

/// One live tungstenite connection with websockets-style keepalive (`ping_interval=15`,
/// `ping_timeout=15`): a protocol ping 15 s after open (and 15 s after each ping was sent, once its pong
/// arrived); no pong within 15 s fails the connection with websockets' 1011 text.
///
/// Keepalive runs while `recv` is being polled (the feeds are always inside `recv` between frames).
/// `recv` is cancel-safe: all timer state lives in `self`, and a frame is only taken off the stream when
/// it is returned.
pub struct TungsteniteTransport {
    ws: WsStream,
    timing: WsTiming,
    next_ping: Instant,
    ping_sent_at: Option<Instant>,
    pong_deadline: Option<Instant>,
    ping_seq: u32,
    closed: bool,
    /// Set when the keepalive failed the connection (websockets `protocol.fail(1011)`): until this
    /// deadline (`close_timeout`) incoming data is discarded while waiting for the server to close TCP;
    /// then `recv` raises the 1011 error. Kept in `self` so `recv` stays cancel-safe.
    fail_deadline: Option<Instant>,
}

/// websockets' `ConnectionClosedError` text after a keepalive timeout (no close frame is processed after
/// `fail()`, so it is always "no close frame received").
const KEEPALIVE_TIMEOUT_TEXT: &str = "sent 1011 (internal error) keepalive ping timeout; no close frame received";

impl TungsteniteTransport {
    fn new(ws: WsStream, timing: WsTiming) -> Self {
        TungsteniteTransport {
            ws,
            timing,
            next_ping: Instant::now() + timing.ping_interval,
            ping_sent_at: None,
            pong_deadline: None,
            ping_seq: 0,
            closed: false,
            fail_deadline: None,
        }
    }
}

#[async_trait(?Send)]
impl WsTransport for TungsteniteTransport {
    async fn send(&mut self, text: String) -> Result<(), FeedError> {
        self.ws.send(Message::text(text)).await.map_err(|e| FeedError(e.to_string()))
    }

    async fn recv(&mut self) -> Result<WsRecv, FeedError> {
        loop {
            if let Some(deadline) = self.fail_deadline {
                // websockets after `fail()`: the parser discards every incoming frame; the reader raises
                // only once the TCP connection is lost (server closed it, or `close_timeout` elapsed and
                // the transport was aborted).
                let ended = tokio::select! {
                    item = self.ws.next() => !matches!(item, Some(Ok(_))),
                    _ = tokio::time::sleep_until(deadline) => true,
                };
                if !ended {
                    continue;
                }
                self.fail_deadline = None;
                return Err(FeedError(KEEPALIVE_TIMEOUT_TEXT.to_string()));
            }
            let ping_due = self.next_ping;
            let pong_deadline = self.pong_deadline;
            let waiting_pong = pong_deadline.is_some();
            tokio::select! {
                item = self.ws.next() => {
                    match item {
                        None => {
                            self.closed = true;
                            return Err(FeedError("no close frame received or sent".to_string()));
                        }
                        Some(Err(e)) => {
                            self.closed = true;
                            return Err(FeedError(tcp_loss_text(e)));
                        }
                        Some(Ok(Message::Text(t))) => return Ok(WsRecv::Text(t.as_str().to_string())),
                        Some(Ok(Message::Binary(b))) => {
                            // json.loads(bytes) decodes UTF-8; invalid bytes raise.
                            return match String::from_utf8(b.to_vec()) {
                                Ok(s) => Ok(WsRecv::Text(s)),
                                Err(e) => Err(FeedError(e.to_string())),
                            };
                        }
                        Some(Ok(Message::Ping(_))) => {
                            // tungstenite queues the pong on read; flush promptly so quiet feeds don't delay peer keepalive
                            let _ = self.ws.flush().await;
                            continue;
                        }
                        Some(Ok(Message::Pong(_))) => {
                            if let Some(sent) = self.ping_sent_at.take() {
                                // websockets: sleep(ping_interval - latency) after the pong
                                self.next_ping = sent + self.timing.ping_interval;
                                self.pong_deadline = None;
                            }
                            continue;
                        }
                        Some(Ok(Message::Close(frame))) => {
                            self.closed = true;
                            // websockets answers the peer's close at once; tungstenite only queues the
                            // reply, so flush it now (bounded by close_timeout).
                            let _ = tokio::time::timeout(Duration::from_secs_f64(WS_CLOSE_TIMEOUT_SEC), self.ws.flush()).await;
                            // websockets OK_CLOSE_CODES = {1000, 1001, 1005}: ConnectionClosedOK (silent end)
                            let (code, reason) = match &frame {
                                None => (1005u16, String::new()),
                                Some(f) => (u16::from(f.code), f.reason.as_str().to_string()),
                            };
                            if matches!(code, 1000 | 1001 | 1005) {
                                return Ok(WsRecv::ClosedOk);
                            }
                            let t = close_text(code, &reason);
                            return Err(FeedError(format!("received {}; then sent {}", t, t)));
                        }
                        Some(Ok(Message::Frame(_))) => continue,
                    }
                }
                _ = tokio::time::sleep_until(ping_due), if !waiting_pong => {
                    self.ping_seq = self.ping_seq.wrapping_add(1);
                    let payload = tokio_tungstenite::tungstenite::Bytes::from(self.ping_seq.to_be_bytes().to_vec());
                    // Arm pong_deadline ONLY after the ping is actually sent: callers (HlBookFeed 5s app-ping,
                    // LighterAccountFeed 1s timeout) cancel `recv()` regularly; arming before `.await` could
                    // leave a phantom deadline when cancelled mid-send -> spurious 1011 keepalive timeout.
                    if let Err(e) = self.ws.send(Message::Ping(payload)).await {
                        self.closed = true;
                        return Err(FeedError(e.to_string()));
                    }
                    let now = Instant::now();
                    self.ping_sent_at = Some(now);
                    self.pong_deadline = Some(now + self.timing.ping_timeout);
                }
                _ = tokio::time::sleep_until(pong_deadline.unwrap_or(ping_due)), if waiting_pong => {
                    // websockets keepalive (asyncio/connection.py `keepalive`): `protocol.fail(1011,
                    // "keepalive ping timeout")` sends a close frame, then the CLIENT waits up to
                    // close_timeout for the server to close TCP before aborting; the reader raises only
                    // then (review-C F2: the port raised at once, i.e. reconnected close_timeout early).
                    use tokio_tungstenite::tungstenite::protocol::frame::{coding::CloseCode, CloseFrame};
                    self.closed = true;
                    self.pong_deadline = None;
                    self.ping_sent_at = None;
                    let deadline = Instant::now() + self.timing.close_timeout;
                    self.fail_deadline = Some(deadline);
                    let frame = CloseFrame { code: CloseCode::Error, reason: "keepalive ping timeout".into() };
                    let _ = tokio::time::timeout_at(deadline, self.ws.send(Message::Close(Some(frame)))).await;
                }
            }
        }
    }

    async fn close(&mut self) {
        if self.closed {
            // already closed by the peer / failed: websockets' close() returns at once
            let _ = tokio::time::timeout(Duration::from_secs(1), self.ws.close(None)).await;
            return;
        }
        self.closed = true;
        // websockets close(): send 1000, wait for the closing handshake up to close_timeout = 10 s.
        let _ = tokio::time::timeout(self.timing.close_timeout, async {
            if self.ws.close(None).await.is_ok() {
                while let Some(Ok(_)) = self.ws.next().await {}
            }
        })
        .await;
    }
}

/// Shared connector handle.
pub type SharedConnector = Rc<dyn WsConnector>;

/// The default connector.
pub fn default_connector() -> SharedConnector {
    Rc::new(TungsteniteConnector)
}

/// Reconnect backoff: starts at 1.0 s, reset to 1.0 by EVERY received frame, after each disconnect sleep
/// `current` then `current = min(current * 2, 30.0)` (1, 2, 4, 8, 16, 30, 30, ...).
#[derive(Debug, Clone, PartialEq)]
pub struct Backoff {
    pub current: f64,
}

impl Default for Backoff {
    fn default() -> Self {
        Backoff { current: 1.0 }
    }
}

impl Backoff {
    pub fn reset(&mut self) {
        self.current = 1.0;
    }
    /// Value to sleep now; doubles (capped at 30) for the next time.
    pub fn next_sleep(&mut self) -> f64 {
        let s = self.current;
        self.current = (self.current * 2.0).min(30.0);
        s
    }
}

/// `_chan_id(channel)` (feeds.py:34-42): first separator present of `:` then `/`; `int(rsplit(sep,1)[1])`
/// with Python `int()` semantics, else None (no fall-through to `/` when `:` was present but unparsable).
pub fn chan_id(channel: &str) -> Option<i64> {
    for sep in [':', '/'] {
        if let Some(pos) = channel.rfind(sep) {
            // PY-QUIRK: book-quote §3.1 — no fall-through to '/' once ':' is present
            return crate::pyfmt::py_int_parse(&channel[pos + sep.len_utf8()..]);
        }
    }
    None
}

// ---------------------------------------------------------------------------------------------
// Python-semantics helpers shared by both feeds
// ---------------------------------------------------------------------------------------------

/// `json.loads(raw)`. (serde_json rejects Python's `NaN`/`Infinity` literals; exchanges never send them.)
pub(crate) fn json_loads(raw: &str) -> Result<serde_json::Value, FeedError> {
    serde_json::from_str(raw).map_err(|e| FeedError(e.to_string()))
}

/// `msg.get(key)` on a json.loads result: a non-dict raises AttributeError.
pub(crate) fn py_get<'a>(msg: &'a serde_json::Value, key: &str) -> Result<Option<&'a serde_json::Value>, FeedError> {
    match msg {
        serde_json::Value::Object(m) => Ok(m.get(key)),
        other => Err(FeedError(format!("'{}' object has no attribute 'get'", py_type_name(other)))),
    }
}

/// Python type name of a json value (error texts only).
pub(crate) fn py_type_name(v: &serde_json::Value) -> &'static str {
    use serde_json::Value;
    match v {
        Value::Null => "NoneType",
        Value::Bool(_) => "bool",
        Value::Number(n) if n.is_f64() => "float",
        Value::Number(_) => "int",
        Value::String(_) => "str",
        Value::Array(_) => "list",
        Value::Object(_) => "dict",
    }
}

/// `int(v or 0)` on a json value (HL `int(d.get("time") or 0)`): falsy -> 0; int as-is; float truncates
/// toward zero (nan/inf raise); numeric str parsed by `int()`; true -> 1; non-empty list/dict raise.
pub(crate) fn py_int_or0(v: Option<&serde_json::Value>) -> Result<i64, FeedError> {
    use serde_json::Value;
    let v = match v {
        Some(v) if crate::book::py_truthy(v) => v,
        _ => return Ok(0),
    };
    match v {
        Value::Bool(_) => Ok(1),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(i)
            } else if let Some(u) = n.as_u64() {
                // DEVIATION: Python ints are unbounded; > i64::MAX ms never occurs (saturate).
                Ok(i64::try_from(u).unwrap_or(i64::MAX))
            } else {
                let f = n.as_f64().unwrap_or(f64::NAN);
                if f.is_nan() {
                    Err(FeedError("cannot convert float NaN to integer".to_string()))
                } else if f.is_infinite() {
                    Err(FeedError("cannot convert float infinity to integer".to_string()))
                } else {
                    Ok(f.trunc() as i64)
                }
            }
        }
        Value::String(s) => crate::pyfmt::py_int_parse(s)
            .ok_or_else(|| FeedError(format!("invalid literal for int() with base 10: {}", crate::pyfmt::repr_str(s)))),
        other => Err(FeedError(format!(
            "int() argument must be a string, a bytes-like object or a real number, not '{}'",
            py_type_name(other)
        ))),
    }
}

/// A `notify()` stamp for this venue at the current wall time.
pub(crate) fn stamp(venue: crate::venue::VenueId, ex_ts_ms: Option<i64>) -> crate::venue::FrameStamp {
    crate::venue::FrameStamp { venue, recv_ts: crate::clock::now(), ex_ts_ms }
}
