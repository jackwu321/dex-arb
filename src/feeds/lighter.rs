//! [C] `LighterBookFeed` (feeds.py:45-130): public `order_book/{market_id}` snapshot + diffs with the
//! one-sided nonce-gap resubscribe.
//!
//! Spec: book-quote.md §3.2 (run loop, `_handle_book`, gap rule `begin_nonce > prev + 1` only, H11),
//! §1.4 (apply_lighter), §3.4 log lines, CB-1; venue-lighter.md §6. Task name `book-hedge`. Logger `feeds`.
//!
//! Frames: `connected` -> send `{"type": "subscribe", "channel": "order_book/N"}`; `ping` -> send
//! `{"type": "pong"}`; `subscribed/order_book` = snapshot; `update/order_book` = diff (dropped until a
//! snapshot). `book.touch()` BEFORE dispatch for every frame (any type).

use crate::book::SharedBook;
use crate::feeds::{chan_id, json_loads, py_get, py_type_name, stamp, Backoff, FeedError, SharedConnector, WsRecv, WsTransport};
use crate::logfmt::names::FEEDS;
use crate::pyfmt::PyArg;
use crate::sync::{self, Event};
use crate::venue::{NotifyFn, VenueId};
use crate::{log_info, log_warning};
use std::rc::Rc;

/// A JSON nonce as Python holds it (`ob.get("nonce")` is stored verbatim; arithmetic/comparison happens
/// later in the gap check, which is where a non-number raises TypeError -> reconnect).
#[derive(Debug, Clone, PartialEq)]
pub enum NonceVal {
    Int(i64),
    /// JSON float, or an int beyond i64 (Python keeps an exact bigint; never happens on Lighter)
    Float(f64),
    /// str / list / dict: Python `str(v)` text kept for the log line; any arithmetic raises TypeError
    NotNum(String),
}

impl NonceVal {
    /// `ob.get(key)` -> None for missing / null.
    fn from_json(v: Option<&serde_json::Value>) -> Option<NonceVal> {
        use serde_json::Value;
        match v? {
            Value::Null => None,
            // bool is an int subclass in Python (True + 1 == 2); `%s` would print True — never sent.
            Value::Bool(b) => Some(NonceVal::Int(*b as i64)),
            Value::Number(n) => Some(match n.as_i64() {
                Some(i) => NonceVal::Int(i),
                None => NonceVal::Float(n.as_f64().unwrap_or(f64::NAN)),
            }),
            Value::String(s) => Some(NonceVal::NotNum(s.clone())),
            other => Some(NonceVal::NotNum(other.to_string())),
        }
    }
    /// `%s` rendering for the gap warning.
    fn arg(&self) -> PyArg {
        match self {
            NonceVal::Int(i) => PyArg::I(*i),
            NonceVal::Float(f) => PyArg::F(*f),
            NonceVal::NotNum(s) => PyArg::Str(s.clone()),
        }
    }
    /// The Int view (tests / diagnostics).
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            NonceVal::Int(i) => Some(*i),
            _ => None,
        }
    }
}

/// `begin > prev + 1` with Python semantics (int exact, int/float mixed as float, others TypeError).
fn gap_test(prev: &NonceVal, begin: &NonceVal) -> Result<bool, FeedError> {
    use NonceVal::*;
    let type_err = || FeedError("unsupported operand type(s) for +: 'str' and 'int'".to_string());
    match (prev, begin) {
        (NotNum(_), _) => Err(type_err()),
        (_, NotNum(_)) => Err(FeedError("'>' not supported between instances of 'str' and 'int'".to_string())),
        (Int(p), Int(b)) => Ok((*b as i128) > (*p as i128) + 1),
        (Int(p), Float(b)) => Ok(*b > (*p as f64) + 1.0),
        (Float(p), Int(b)) => Ok((*b as f64) > *p + 1.0),
        (Float(p), Float(b)) => Ok(*b > *p + 1.0),
    }
}

/// `json.dumps({"type": "subscribe", "channel": f"order_book/{market_id}"})`.
pub fn subscribe_msg(market_id: i64) -> String {
    format!(r#"{{"type": "subscribe", "channel": "order_book/{}"}}"#, market_id)
}

/// `json.dumps({"type": "unsubscribe", "channel": f"order_book/{market_id}"})`.
pub fn unsubscribe_msg(market_id: i64) -> String {
    format!(r#"{{"type": "unsubscribe", "channel": "order_book/{}"}}"#, market_id)
}

/// `json.dumps({"type": "pong"})`.
pub const PONG: &str = r#"{"type": "pong"}"#;

/// LighterBookFeed state. `notify` records `FrameStamp { venue, recv_ts, ex_ts_ms }`, carrying
/// Lighter's `timestamp` (ms) when present on snapshot/diff frames.
pub struct LighterBookFeed {
    pub venue: VenueId,
    /// `"LIGHTER"`
    pub name: String,
    pub ws_url: String,
    pub market_id: i64,
    pub book: SharedBook,
    pub notify: NotifyFn,
    pub connector: SharedConnector,
    /// `_nonce`: last snapshot/diff `nonce` exactly as received (None = missing/null)
    pub nonce: Option<NonceVal>,
    pub synced: bool,
    pub backoff: Backoff,
}

impl LighterBookFeed {
    pub fn new(venue: VenueId, name: &str, ws_url: &str, market_id: i64, book: SharedBook, notify: NotifyFn, connector: SharedConnector) -> Self {
        LighterBookFeed {
            venue,
            name: name.to_string(),
            ws_url: ws_url.to_string(),
            market_id,
            book,
            notify,
            connector,
            nonce: None,
            synced: false,
            backoff: Backoff::default(),
        }
    }

    fn notify_now(&self) {
        self.notify_stamp(None);
    }

    fn notify_stamp(&self, ex_ts_ms: Option<i64>) {
        (self.notify)(stamp(self.venue, ex_ts_ms));
    }

    /// `run(stop)` (feeds.py:95-130). Logs `[%s] connected (%s)`; after any exit `book.ready = False`,
    /// notify, sleep backoff (also after a clean close).
    ///
    /// Task abort (shutdown) = Python `CancelledError`: nothing after the await point runs.
    pub async fn run(mut self, stop: Rc<Event>) {
        while !stop.is_set() {
            let res = match self.connector.connect(&self.ws_url).await {
                Err(e) => Err(e),
                Ok(mut ws) => {
                    let r = self.session(ws.as_mut(), &stop).await;
                    // `async with` __aexit__ (close handshake; no-op when already closed)
                    ws.close().await;
                    r
                }
            };
            if let Err(e) = res {
                log_warning!(FEEDS, "[%s] ws error: %s — reconnect in %.0fs", self.name.as_str(), e.to_string(), self.backoff.current);
            }
            self.book.borrow_mut().ready = false;
            self.notify_now();
            if stop.is_set() {
                break;
            }
            let secs = self.backoff.next_sleep();
            sync::sleep(secs).await;
        }
    }

    /// Body of `async with ws_connect(...) as ws:` (feeds.py:100-119). `Ok` = clean end (no warning).
    async fn session(&mut self, ws: &mut dyn WsTransport, stop: &Event) -> Result<(), FeedError> {
        log_info!(FEEDS, "[%s] connected (%s)", self.name.as_str(), self.ws_url.as_str());
        self.book.borrow_mut().clear();
        self.nonce = None;
        self.synced = false;
        loop {
            let raw = match ws.recv().await? {
                WsRecv::ClosedOk => return Ok(()),
                WsRecv::Text(raw) => raw,
            };
            self.backoff.reset();
            let msg = json_loads(&raw)?;
            let t = py_get(&msg, "type")?.and_then(|v| v.as_str()).map(str::to_string);
            self.book.borrow_mut().touch(); // BEFORE dispatch, for every frame
            match t.as_deref() {
                Some("update/order_book") => self.handle_book(ws, &msg, false).await?,
                Some("subscribed/order_book") => self.handle_book(ws, &msg, true).await?,
                Some("connected") => ws.send(subscribe_msg(self.market_id)).await?,
                Some("ping") => ws.send(PONG.to_string()).await?,
                _ => {} // e.g. "error": ignored, but it has touched the book (H6)
            }
            if stop.is_set() {
                return Ok(());
            }
        }
    }

    /// `_handle_book(ws, msg, snapshot)` (feeds.py:62-93). On a gap: WARNING
    /// `[%s] diff gap (had %s, got %s) — resubscribing`, clear + notify, send unsubscribe then subscribe.
    pub async fn handle_book(&mut self, ws: &mut dyn WsTransport, msg: &serde_json::Value, snapshot: bool) -> Result<(), FeedError> {
        use serde_json::Value;
        // `_chan_id(msg.get("channel", ""))`: a non-str channel raises TypeError on `sep in channel`
        let ch = match py_get(msg, "channel")? {
            None => String::new(),
            Some(Value::String(s)) => s.clone(),
            Some(other) => {
                return Err(FeedError(format!("argument of type '{}' is not iterable", py_type_name(other))));
            }
        };
        if chan_id(&ch) != Some(self.market_id) {
            return Ok(());
        }
        let ob = match py_get(msg, "order_book")? {
            Some(v) => v,
            None => return Err(FeedError("'order_book'".to_string())), // KeyError
        };
        if snapshot {
            self.nonce = NonceVal::from_json(py_get(ob, "nonce")?);
            self.synced = true;
            let ex_ts = msg.get("timestamp").and_then(Value::as_i64).filter(|t| *t > 0);
            let counts = {
                let mut b = self.book.borrow_mut();
                b.apply_lighter_json(ob, true).map_err(|e| FeedError(e.0))?;
                if let Some(ts) = ex_ts {
                    b.stamp_lag_ms(ts);
                }
                (b.bids.len(), b.asks.len())
            };
            log_info!(FEEDS, "[%s] snapshot: %d bids / %d asks", self.name.as_str(), counts.0, counts.1);
            self.notify_stamp(ex_ts);
            return Ok(());
        }
        if !self.synced {
            return Ok(()); // no snapshot yet (fresh connection, or one pending after a gap)
        }
        let begin = NonceVal::from_json(py_get(ob, "begin_nonce")?);
        let end = NonceVal::from_json(py_get(ob, "nonce")?);
        if let (Some(prev), Some(b)) = (&self.nonce, &begin) {
            // PY-QUIRK: book-quote §3.2 / H11 — one-sided gap rule, off while the nonce is None
            if gap_test(prev, b)? {
                log_warning!(FEEDS, "[%s] diff gap (had %s, got %s) — resubscribing", self.name.as_str(), prev.arg(), b.arg());
                self.nonce = None;
                self.synced = false;
                self.book.borrow_mut().clear();
                self.notify_now();
                ws.send(unsubscribe_msg(self.market_id)).await?;
                ws.send(subscribe_msg(self.market_id)).await?;
                return Ok(());
            }
        }
        if end.is_some() {
            self.nonce = end;
        }
        let ex_ts = msg.get("timestamp").and_then(Value::as_i64).filter(|t| *t > 0);
        {
            let mut b = self.book.borrow_mut();
            b.apply_lighter_json(ob, false).map_err(|e| FeedError(e.0))?;
            if let Some(ts) = ex_ts {
                b.stamp_lag_ms(ts);
            }
        }
        self.notify_stamp(ex_ts);
        Ok(())
    }
}
