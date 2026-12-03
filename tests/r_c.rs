//! [review C] Adversarial parity tests for book.rs / feeds (review-C-books-feeds.md).

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::rc::Rc;

use async_trait::async_trait;
use entropy_arb_rs::book::{plan_arb, OrderBook, PlanParams, Side};
use entropy_arb_rs::clock::{self, Clock};
use entropy_arb_rs::feeds::hl::HlBookFeed;
use entropy_arb_rs::feeds::{FeedError, WsConnector, WsRecv, WsTransport};
use entropy_arb_rs::logfmt;
use entropy_arb_rs::pyfmt::repr_f64;
use entropy_arb_rs::sync::Event;
use entropy_arb_rs::venue::{FrameStamp, NotifyFn, VenueId};
use serde_json::{json, Value};

struct FixedClock(Cell<f64>);
impl Clock for FixedClock {
    fn wall(&self) -> f64 {
        self.0.get()
    }
    fn mono(&self) -> f64 {
        0.0
    }
}

fn fixed_clock(t: f64) -> Rc<FixedClock> {
    let c = Rc::new(FixedClock(Cell::new(t)));
    clock::set_clock(c.clone());
    c
}

fn snap(b: &OrderBook) -> Value {
    let r = |x: Option<f64>| x.map(|v| Value::String(repr_f64(v))).unwrap_or(Value::Null);
    let mut mv = vec![];
    for s in [Side::Bid, Side::Ask] {
        for w in [0.5, 2.0, 10.0] {
            mv.push(Value::String(repr_f64(b.top_move_bps(s, w))));
        }
    }
    serde_json::json!({
        "bids": b.sorted_bids().iter().map(|(p, s)| vec![repr_f64(*p), repr_f64(*s)]).collect::<Vec<_>>(),
        "asks": b.sorted_asks().iter().map(|(p, s)| vec![repr_f64(*p), repr_f64(*s)]).collect::<Vec<_>>(),
        "ready": b.ready, "lu": repr_f64(b.last_update_ts), "alive": repr_f64(b.alive_ts),
        "tct": repr_f64(b.top_change_ts), "mid": r(b.mid()), "exts": b.ex_ts,
        "hist": b.top_hist.len(),
        "mv": mv,
        "fresh": [b.is_fresh(0.0), b.is_fresh(1.0), b.is_fresh(5.0)],
        "quiet": repr_f64(b.top_quiet_sec()),
    })
}

fn pf(v: &Value) -> f64 {
    v.as_str().unwrap().parse().unwrap()
}

/// Differential fuzz vs `entropy_arb/book.py` (generator: review-C notes, `gen.py`/`gen3.py`). Runs only
/// when `RC_FUZZ` names a vector file; 9,123 + 28,947 book ops and 24,000 plans matched bit-exactly.
#[test]
fn fuzz_vs_python() {
    let Ok(path) = std::env::var("RC_FUZZ") else { return };
    let data: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let clk = fixed_clock(0.0);
    let mut fails = 0;
    for case in data["books"].as_array().unwrap() {
        let mut b = OrderBook::new();
        for (k, op) in case["ops"].as_array().unwrap().iter().enumerate() {
            clk.0.set(pf(&op["t"]));
            match op["kind"].as_str().unwrap() {
                "lsnap" => b.apply_lighter_json(&op["ob"], true).unwrap(),
                "ldiff" => b.apply_lighter_json(&op["ob"], false).unwrap(),
                "hl" => b.apply_hl_json(&op["levels"], op["ex"].as_i64().unwrap()).unwrap(),
                "bbo" => b.apply_hl_bbo_json(&op["bid"], &op["ask"], op["ex"].as_i64().unwrap()).unwrap(),
                "touch" => b.touch(),
                "clear" => b.clear(),
                _ => unreachable!(),
            }
            clk.0.set(pf(&op["t2"]));
            let got = snap(&b);
            if got != op["out"] {
                fails += 1;
                if fails < 5 {
                    eprintln!("book seed {} op {} {}\n got {}\n exp {}", case["seed"], k, op["kind"], got, op["out"]);
                }
                break;
            }
        }
    }
    for (i, case) in data["plans"].as_array().unwrap().iter().enumerate() {
        let mut bb = OrderBook::new();
        let mut sb = OrderBook::new();
        bb.apply_hl_json(&serde_json::json!([[], case["asks"]]), 0).unwrap();
        sb.apply_hl_json(&serde_json::json!([case["bids"], []]), 0).unwrap();
        let kw = &case["kw"];
        let p = PlanParams {
            threshold_bps: pf(&kw["threshold_bps"]),
            buy_fee_bps: pf(&kw["buy_fee_bps"]),
            sell_fee_bps: pf(&kw["sell_fee_bps"]),
            take_fraction: pf(&kw["take_fraction"]),
            cap_notional: pf(&kw["cap_notional"]),
            min_base: pf(&kw["min_base"]),
            min_notional: pf(&kw["min_notional"]),
            size_step: pf(&kw["size_step"]),
        };
        let (plan, reason) = plan_arb(&bb, &sb, &p);
        let mut got = serde_json::json!({"reason": reason.as_str()});
        if let Some(pl) = plan {
            let o = got.as_object_mut().unwrap();
            for (k, v) in [
                ("qty", pl.qty),
                ("buy_limit", pl.buy_limit),
                ("sell_limit", pl.sell_limit),
                ("buy_notional", pl.buy_notional),
                ("sell_notional", pl.sell_notional),
                ("q_max", pl.q_max),
                ("q_max_notional", pl.q_max_notional),
                ("top_premium_bps", pl.top_premium_bps),
                ("marginal_premium_bps", pl.marginal_premium_bps),
                ("buy_fee", pl.buy_fee),
                ("sell_fee", pl.sell_fee),
                ("gross", pl.gross_edge_usd()),
                ("exp", pl.exp_edge_usd()),
            ] {
                o.insert(k.to_string(), Value::String(repr_f64(v)));
            }
        }
        if got != case["out"] {
            fails += 1;
            if fails < 10 {
                eprintln!("plan {} got {}\n exp {}", i, got, case["out"]);
            }
        }
    }
    clock::reset_clock();
    assert_eq!(fails, 0);
}

/// Differential fuzz of `float(str)` / `_chan_id` (generator `gen2.py`). Runs only when `RC_FUZZ2` is
/// set. Only Unicode (non-ASCII) decimal digits differ -> F4 handoff below.
#[test]
fn fuzz2_float_and_chan() {
    let Ok(path) = std::env::var("RC_FUZZ2") else { return };
    let data: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let mut fails = 0;
    for c in data["floats"].as_array().unwrap() {
        let s = c[0].as_str().unwrap();
        let got = entropy_arb_rs::pyfmt::py_float_parse(s).map(repr_f64);
        let exp = c[1].as_str().map(str::to_string);
        if got != exp {
            fails += 1;
            eprintln!("float {:?}: got {:?} exp {:?}", s, got, exp);
        }
    }
    for c in data["chans"].as_array().unwrap() {
        let s = c[0].as_str().unwrap();
        let got = entropy_arb_rs::feeds::chan_id(s);
        let exp = c[1].as_i64();
        if got != exp {
            fails += 1;
            eprintln!("chan {:?}: got {:?} exp {:?}", s, got, c[1]);
        }
    }
    assert_eq!(fails, 0);
}

// =============================================================================================
// scripted fake websocket (send of an app ping can be made to fail)
// =============================================================================================

#[derive(Debug, Clone)]
enum St {
    Frame(String),
    Wait(f64),
    Fail(String),
}

struct Fake {
    steps: VecDeque<St>,
    wait_until: Option<tokio::time::Instant>,
    fail_ping: bool,
    log: Rc<RefCell<Vec<String>>>,
}

#[async_trait(?Send)]
impl WsTransport for Fake {
    async fn send(&mut self, text: String) -> Result<(), FeedError> {
        if self.fail_ping && text.contains("ping") {
            self.log.borrow_mut().push(format!("send-fail {text}"));
            return Err(FeedError("sent 1011 (internal error); no close frame received".into()));
        }
        self.log.borrow_mut().push(format!("send {text}"));
        Ok(())
    }
    async fn recv(&mut self) -> Result<WsRecv, FeedError> {
        loop {
            let st = match self.steps.front() {
                None => return Ok(WsRecv::ClosedOk),
                Some(s) => s.clone(),
            };
            match st {
                St::Wait(secs) => {
                    let until = *self.wait_until.get_or_insert_with(|| tokio::time::Instant::now() + std::time::Duration::from_secs_f64(secs));
                    tokio::time::sleep_until(until).await;
                    self.wait_until = None;
                    self.steps.pop_front();
                }
                St::Frame(t) => {
                    self.steps.pop_front();
                    return Ok(WsRecv::Text(t));
                }
                St::Fail(e) => {
                    self.steps.pop_front();
                    return Err(FeedError(e));
                }
            }
        }
    }
    async fn close(&mut self) {
        self.log.borrow_mut().push("close".into());
    }
}

/// First connect returns the scripted fake; the next one sets `stop` and fails with "done".
struct OneShot {
    first: RefCell<Option<Fake>>,
    stop: Rc<Event>,
}

#[async_trait(?Send)]
impl WsConnector for OneShot {
    async fn connect(&self, _url: &str) -> Result<Box<dyn WsTransport>, FeedError> {
        match self.first.borrow_mut().take() {
            Some(f) => Ok(Box::new(f)),
            None => {
                self.stop.set();
                Err(FeedError("done".into()))
            }
        }
    }
}

/// F1 (P1): HL `_pinger` send failure only ends the pinger (feeds.py:174-178); the reader keeps
/// consuming frames and the connection ends the way the reader sees it. Python (sim_ping2.py, websockets
/// stubbed, same script): frames at 1.0 and 5.5 applied, ping at 5.0 fails -> close(), reader raises at
/// 6.0 -> WARNING `ws error: no close frame received or sent — reconnect in 1s`; notifies at
/// [1.0, 5.5, 6.0, 7.0]; final book bids [(1.55, 4.0), (1.5, 2.0)] asks [(1.58, 5.0), (1.6, 3.0)].
#[tokio::test(start_paused = true)]
async fn r_c_hl_pinger_failure_does_not_end_reader() {
    logfmt::capture_start();
    let stop = Event::new();
    let log = Rc::new(RefCell::new(Vec::new()));
    let fake = Fake {
        steps: vec![
            St::Wait(1.0),
            St::Frame(json!({"channel": "l2Book", "data": {"coin": "io:TKN", "time": 100, "levels": [[{"px": "1.5", "sz": "2", "n": 1}], [{"px": "1.6", "sz": "3", "n": 1}]]}}).to_string()),
            St::Wait(4.5),
            St::Frame(json!({"channel": "bbo", "data": {"coin": "io:TKN", "time": 200, "bbo": [{"px": "1.55", "sz": "4", "n": 1}, {"px": "1.58", "sz": "5", "n": 1}]}}).to_string()),
            St::Wait(0.5),
            St::Fail("no close frame received or sent".into()),
        ]
        .into(),
        wait_until: None,
        fail_ping: true,
        log: log.clone(),
    };
    let conn = Rc::new(OneShot { first: RefCell::new(Some(fake)), stop: stop.clone() });
    let t0 = tokio::time::Instant::now();
    let nots: Rc<RefCell<Vec<f64>>> = Rc::new(RefCell::new(Vec::new()));
    let n2 = nots.clone();
    let notify: NotifyFn = Rc::new(move |_s: FrameStamp| {
        n2.borrow_mut().push(((tokio::time::Instant::now() - t0).as_secs_f64() * 10.0).round() / 10.0)
    });
    let book = OrderBook::shared();
    let feed = HlBookFeed::new(VenueId::Entropy, "ENTROPY", "wss://x", "io:TKN", book.clone(), notify, true, conn);
    feed.run(stop).await;
    let msgs = logfmt::capture_take_msgs();
    assert_eq!(
        msgs,
        vec![
            "[ENTROPY] connected (official ws, io:TKN)",
            "[ENTROPY] snapshot: 1 bids / 1 asks",
            "[ENTROPY] ws error: no close frame received or sent — reconnect in 1s",
            "[ENTROPY] ws error: done — reconnect in 2s",
        ]
    );
    assert_eq!(*nots.borrow(), vec![1.0, 5.5, 6.0, 7.0]);
    let b = book.borrow();
    assert_eq!(b.sorted_bids(), vec![(1.55, 4.0), (1.5, 2.0)]);
    assert_eq!(b.sorted_asks(), vec![(1.58, 5.0), (1.6, 3.0)]);
    assert!(!b.ready);
    assert_eq!((tokio::time::Instant::now() - t0).as_secs_f64(), 7.0);
    // exactly one ping attempt (the pinger is gone after the failure), close by the pinger and by __aexit__
    let l = log.borrow();
    assert_eq!(l.iter().filter(|x| x.starts_with("send-fail")).count(), 1);
    assert_eq!(l.iter().filter(|x| *x == "close").count(), 2);
}

fn snapb(b: &OrderBook) -> Value {
    json!({
        "bids": b.sorted_bids().iter().map(|(p, s)| vec![repr_f64(*p), repr_f64(*s)]).collect::<Vec<_>>(),
        "asks": b.sorted_asks().iter().map(|(p, s)| vec![repr_f64(*p), repr_f64(*s)]).collect::<Vec<_>>(),
        "ready": b.ready, "exts": b.ex_ts, "lu": repr_f64(b.last_update_ts), "alive": repr_f64(b.alive_ts),
        "tct": repr_f64(b.top_change_ts), "hist": b.top_hist.len(),
    })
}

struct Rec(Rc<RefCell<Vec<String>>>);
#[async_trait(?Send)]
impl WsTransport for Rec {
    async fn send(&mut self, text: String) -> Result<(), FeedError> {
        self.0.borrow_mut().push(text);
        Ok(())
    }
    async fn recv(&mut self) -> Result<WsRecv, FeedError> {
        Ok(WsRecv::ClosedOk)
    }
    async fn close(&mut self) {}
}

/// Differential fuzz of HL `_on_frame` and Lighter frame dispatch + `_handle_book` with malformed shapes
/// (generator `gen4.py`/`gen5.py`, websockets stubbed). Runs only when `RC_FUZZ4` is set. With NaN prices
/// and bool nonces excluded (P2 wontfix, see notes) 1,200 sequences match exactly (errors, partial
/// applies, notifies, logs, sends, nonce, timestamps).
#[tokio::test]
async fn fuzz4_feed_frames() {
    use entropy_arb_rs::feeds::lighter::{LighterBookFeed, NonceVal};
    let Ok(path) = std::env::var("RC_FUZZ4") else { return };
    let data: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let clk = fixed_clock(0.0);
    logfmt::capture_start();
    let mut fails = 0;
    let stop = Event::new();
    for (ci, case) in data["hl"].as_array().unwrap().iter().enumerate() {
        let n = Rc::new(Cell::new(0u32));
        let n2 = n.clone();
        let notify: NotifyFn = Rc::new(move |_s: FrameStamp| n2.set(n2.get() + 1));
        let conn = Rc::new(OneShot { first: RefCell::new(None), stop: stop.clone() });
        let mut f = HlBookFeed::new(VenueId::Entropy, "ENTROPY", "wss://x", "io:TKN", OrderBook::shared(), notify, true, conn);
        for (k, st) in case.as_array().unwrap().iter().enumerate() {
            clk.0.set(pf(&st["t"]));
            logfmt::capture_take();
            let err = f.on_frame(&st["frame"]).is_err();
            let got = json!({"err": err, "n": n.get(), "log": logfmt::capture_take_msgs(), "book": snapb(&f.book.borrow())});
            let exp = json!({"err": st["err"].as_str().is_some(), "n": st["n"], "log": st["log"], "book": st["book"]});
            if got != exp {
                fails += 1;
                if fails < 6 {
                    eprintln!("hl case {ci} step {k} frame {}\n got {got}\n exp {exp}", st["frame"]);
                }
                break;
            }
            if st.get("reset").is_some() {
                f.book.borrow_mut().clear();
                f.snapped = false;
            }
        }
    }
    for (ci, case) in data["lt"].as_array().unwrap().iter().enumerate() {
        let n = Rc::new(Cell::new(0u32));
        let n2 = n.clone();
        let notify: NotifyFn = Rc::new(move |_s: FrameStamp| n2.set(n2.get() + 1));
        let conn = Rc::new(OneShot { first: RefCell::new(None), stop: stop.clone() });
        let mut f = LighterBookFeed::new(VenueId::Hedge, "LIGHTER", "wss://l", 4097, OrderBook::shared(), notify, conn);
        let sent = Rc::new(RefCell::new(Vec::new()));
        let mut ws = Rec(sent.clone());
        for (k, st) in case.as_array().unwrap().iter().enumerate() {
            clk.0.set(pf(&st["t"]));
            logfmt::capture_take();
            sent.borrow_mut().clear();
            let msg = &st["frame"];
            let res: Result<(), FeedError> = async {
                let t = match msg {
                    Value::Object(m) => m.get("type").and_then(|v| v.as_str()).map(str::to_string),
                    _ => return Err(FeedError("attr".into())),
                };
                f.book.borrow_mut().touch();
                match t.as_deref() {
                    Some("update/order_book") => f.handle_book(&mut ws, msg, false).await,
                    Some("subscribed/order_book") => f.handle_book(&mut ws, msg, true).await,
                    _ => Ok(()),
                }
            }
            .await;
            let nonce = match &f.nonce {
                None => Value::Null,
                Some(NonceVal::Int(i)) => Value::String(i.to_string()),
                Some(NonceVal::Float(x)) => Value::String(repr_f64(*x)),
                Some(NonceVal::NotNum(_)) => Value::String("other".into()),
            };
            let got = json!({"err": res.is_err(), "n": n.get(), "log": logfmt::capture_take_msgs(), "sent": *sent.borrow(),
                             "book": snapb(&f.book.borrow()), "synced": f.synced, "nonce": nonce});
            let exp = json!({"err": st["err"].as_str().is_some(), "n": st["n"], "log": st["log"], "sent": st["sent"],
                             "book": st["book"], "synced": st["synced"], "nonce": st["nonce"]});
            if got != exp {
                fails += 1;
                if fails < 12 {
                    eprintln!("lighter case {ci} step {k} frame {}\n got {got}\n exp {exp}", st["frame"]);
                }
                break;
            }
        }
    }
    clock::reset_clock();
    assert_eq!(fails, 0);
}

/// F2 (P1): websockets keepalive timeout = `protocol.fail(1011)`: the client sends a close frame, DISCARDS
/// incoming frames and waits up to close_timeout for the server to close TCP; the reader raises only then.
/// Python ground truth (websockets 17.3, `ka.py`, ping_interval=0.2, ping_timeout=0.2, close_timeout=1.0,
/// server never answers pings and sends a text frame at 0.5 s): `ConnectionClosedError` at 1.41 s,
/// text `sent 1011 (internal error) keepalive ping timeout; no close frame received`, frames []. The port
/// raised at 0.4 s (production: 30 s instead of 40 s -> reconnect 10 s early).
#[tokio::test]
async fn r_c_keepalive_timeout_waits_close_timeout_and_discards_frames() {
    use entropy_arb_rs::feeds::{connect_with_timing, WsTiming};
    use futures_util::SinkExt;
    use std::time::Duration;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.expect("accept");
        let mut ws = tokio_tungstenite::accept_async(tcp).await.expect("handshake");
        tokio::time::sleep(Duration::from_millis(500)).await;
        // never reads -> never answers the client's ping
        let _ = ws.send(tokio_tungstenite::tungstenite::Message::text("hi")).await;
        tokio::time::sleep(Duration::from_secs(4)).await;
        drop(ws);
    });
    let timing = WsTiming { ping_interval: Duration::from_millis(200), ping_timeout: Duration::from_millis(200), close_timeout: Duration::from_secs(1) };
    let t0 = std::time::Instant::now();
    let mut ws = connect_with_timing(&format!("ws://{addr}"), timing).await.expect("connect");
    let r = ws.recv().await;
    let dt = t0.elapsed().as_secs_f64();
    assert_eq!(r, Err(FeedError("sent 1011 (internal error) keepalive ping timeout; no close frame received".into())), "frame at 0.5 s must be discarded");
    assert!((1.3..2.5).contains(&dt), "raised at {dt:.2}s, Python 1.41s");
    ws.close().await;
    server.abort();
}

/// F2 cancel-safety: the account feed polls `recv` under a short timeout; a cancelled `recv` during the
/// close wait must not turn into a delivered frame or a clean close.
#[tokio::test]
async fn r_c_keepalive_timeout_close_wait_is_cancel_safe() {
    use entropy_arb_rs::feeds::{connect_with_timing, WsTiming};
    use futures_util::SinkExt;
    use std::time::Duration;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.expect("accept");
        let mut ws = tokio_tungstenite::accept_async(tcp).await.expect("handshake");
        tokio::time::sleep(Duration::from_millis(500)).await;
        let _ = ws.send(tokio_tungstenite::tungstenite::Message::text("hi")).await;
        tokio::time::sleep(Duration::from_secs(4)).await;
        drop(ws);
    });
    let timing = WsTiming { ping_interval: Duration::from_millis(200), ping_timeout: Duration::from_millis(200), close_timeout: Duration::from_secs(1) };
    let t0 = std::time::Instant::now();
    let mut ws = connect_with_timing(&format!("ws://{addr}"), timing).await.expect("connect");
    let r = loop {
        if let Ok(r) = tokio::time::timeout(Duration::from_millis(150), ws.recv()).await {
            break r;
        }
    };
    let dt = t0.elapsed().as_secs_f64();
    assert_eq!(r, Err(FeedError("sent 1011 (internal error) keepalive ping timeout; no close frame received".into())));
    assert!((1.3..2.5).contains(&dt), "raised at {dt:.2}s");
    ws.close().await;
    server.abort();
}

/// F3 (P2, log text): a TCP connection lost without a close frame (FIN or RST) is websockets'
/// `ConnectionClosedError("no close frame received or sent")` (eof.py, websockets 17.3: both cases print
/// exactly that, after delivering the pending frame).
#[tokio::test]
async fn r_c_tcp_loss_text_is_no_close_frame() {
    use entropy_arb_rs::feeds::TungsteniteConnector;
    use futures_util::SinkExt;
    for rst in [false, true] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.expect("accept");
            let mut ws = tokio_tungstenite::accept_async(tcp).await.expect("handshake");
            let _ = ws.send(tokio_tungstenite::tungstenite::Message::text("hi")).await;
            let tcp = ws.into_inner();
            if rst {
                #[allow(deprecated)]
                let _ = tcp.set_linger(Some(std::time::Duration::ZERO));
            }
            drop(tcp);
        });
        let mut ws = TungsteniteConnector.connect(&format!("ws://{addr}")).await.expect("connect");
        // an RST may discard the pending "hi" in the client's kernel buffer: read until the error
        let err = loop {
            match ws.recv().await {
                Ok(WsRecv::Text(t)) => assert_eq!(t, "hi"),
                Ok(WsRecv::ClosedOk) => panic!("clean close, rst={rst}"),
                Err(e) => break e,
            }
        };
        assert_eq!(err, FeedError("no close frame received or sent".into()), "rst={rst}");
        ws.close().await;
        let _ = server.await;
    }
}

/// F4 (P2): Python `float()` / `int()` accept any Unicode decimal digit (`float("١٢") == 12.0`,
/// `_chan_id("order_book:٤٠٩٧") == 4097`); `pyfmt::py_float_parse` / `py_int_parse` accept ASCII only.
/// Exchanges never send these. Fix belongs to pyfmt.rs (owner A).
#[test]
fn r_c_unicode_digits_like_python() {
    assert_eq!(entropy_arb_rs::pyfmt::py_float_parse("\u{661}\u{662}"), Some(12.0));
    assert_eq!(entropy_arb_rs::pyfmt::py_float_parse("1.0\u{660}"), Some(1.0));
    assert_eq!(entropy_arb_rs::feeds::chan_id("order_book:\u{664}\u{660}\u{669}\u{667}"), Some(4097));
}

/// Milestone 1.4: cancelling `TungsteniteTransport::recv()` frequently (like HlBookFeed's 5s app-ping
/// colliding with the 15s protocol ping, or LighterAccountFeed's 1s recv timeout) must not arm a
/// phantom pong_deadline or trigger spurious 1011 keepalive timeouts.
#[tokio::test]
async fn r_c_keepalive_ping_survives_frequent_recv_cancellation() {
    use entropy_arb_rs::feeds::{connect_with_timing, WsTiming};
    use futures_util::{SinkExt, StreamExt};
    use std::time::Duration;
    use tokio_tungstenite::tungstenite::Message;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.expect("accept");
        let mut ws = tokio_tungstenite::accept_async(tcp).await.expect("handshake");
        let mut tick = tokio::time::interval(Duration::from_millis(80));
        loop {
            tokio::select! {
                _ = tick.tick() => {
                    if ws.send(Message::text(r#"{"channel":"pong"}"#)).await.is_err() {
                        break;
                    }
                }
                msg = ws.next() => match msg {
                    Some(Ok(Message::Ping(p))) => {
                        if ws.send(Message::Pong(p)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Text(_))) => {}
                    _ => break,
                }
            }
        }
    });

    let timing = WsTiming {
        ping_interval: Duration::from_millis(120),
        ping_timeout: Duration::from_millis(180),
        close_timeout: Duration::from_millis(300),
    };
    let mut ws = connect_with_timing(&format!("ws://{addr}"), timing).await.expect("connect");
    let end = std::time::Instant::now() + Duration::from_millis(800);
    let mut frames = 0usize;
    while std::time::Instant::now() < end {
        // Repeatedly cancel recv() on a 40ms cadence (colliding with 120ms ping_interval) and send app pings
        match tokio::time::timeout(Duration::from_millis(40), ws.recv()).await {
            Ok(Ok(WsRecv::Text(_))) => frames += 1,
            Ok(Ok(WsRecv::ClosedOk)) => panic!("unexpected clean close"),
            Ok(Err(e)) => panic!("unexpected keepalive/ws error: {e}"),
            Err(_) => {
                ws.send(r#"{"method": "ping"}"#.to_string()).await.expect("app ping");
            }
        }
    }
    assert!(frames >= 3, "expected relayed frames while keepalive ran, got {frames}");
    ws.close().await;
    server.abort();
}
