//! [E] Parity tests for `venue::lighter`, `venue::lighter_ffi`, `venue::lighter_account`.
//!
//! Python references: tests/test_lighter_auth_refresh.py :83 :97 :108; test_review_unknown.py :100;
//! test_review_group3.py :49 :163 :205; test_engine_review.py :213 :413 (tests.md §2.10), plus new tests:
//! terminal-cache eviction, `_handle_orders` parse split, `base_amount`/`price` ties-to-even, decision
//! table rows A-F with a fake SDK, SDK response classification, and an FFI smoke test against the
//! lighter-python a38b640 Go signer (macOS arm64 only). Golden numbers come from CPython 3.9 / the
//! Python SDK run with the same inputs (scratchpad e_lighter/golden.py).

use async_trait::async_trait;
use entropy_arb_rs::clock;
use entropy_arb_rs::config::{ConfVenueKind, LighterCreds, LighterProfile, VenueConf};
use entropy_arb_rs::feeds::{FeedError, WsConnector, WsRecv, WsTransport};
use entropy_arb_rs::logfmt;
use entropy_arb_rs::venue::lighter::{
    sdk_classify, trim_exc, usdc_amount_units, with_managed_nonce, ApiException, LighterMarket, LighterSdk, LighterVenue, NonceManager, RespSendTx, RestGet, SdkError, SdkModel,
    TxTriple,
};
use entropy_arb_rs::venue::lighter_account::{AccountFeedTiming, AccountOrdersFeed, AccountOrdersShared, TerminalCache, Watch};
use entropy_arb_rs::venue::lighter_ffi::CreateOrderArgs;
use entropy_arb_rs::venue::{LighterOptions, TerminalInfo, Venue, VenueError, VenueId};
use serde_json::{json, Value};
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::Future;
use std::path::PathBuf;
use std::rc::Rc;
use std::time::Duration;

// ---------------------------------------------------------------------------------------------
// harness
// ---------------------------------------------------------------------------------------------

/// Paused current-thread runtime + LocalSet + TestClock (wall time follows tokio's paused clock).
fn run_paused<F: Future>(f: F) -> F::Output {
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().expect("runtime");
    let local = tokio::task::LocalSet::new();
    local.block_on(&rt, async move {
        clock::set_clock(clock::TestClock::new(1_762_300_000.0));
        logfmt::capture_start();
        let out = f.await;
        clock::reset_clock();
        out
    })
}

fn msgs() -> Vec<String> {
    logfmt::capture_take_msgs()
}

fn conf() -> VenueConf {
    VenueConf {
        key: "hedge".to_string(),
        kind: ConfVenueKind::Lighter,
        label: "LIGHTER".to_string(),
        symbol: "TKN".to_string(),
        fee_bps: 0.0,
        maker_fee_bps: 0.0,
        cap_usd: 2450.0,
        orders_per_min: 10,
        hl_dex: String::new(),
        hl_creds: None,
        lighter_profile: Some(LighterProfile {
            name: "mainnet".to_string(),
            api_url: "https://mainnet.zklighter.elliot.ai".to_string(),
            ws_url: "wss://mainnet.zklighter.elliot.ai/stream".to_string(),
            chain_id: 304,
        }),
        lighter_creds: Some(LighterCreds { account_index: Some(1), api_key_index: Some(4), api_private_key: None }),
        var_wallet: None,
        var_ws_port: 0,
        var_rest_port: 0,
        var_cmd_port: 0,
        var_size_decimals: 0,
        var_max_slippage: 0.0,
    }
}

fn tkn_market() -> LighterMarket {
    LighterMarket { market_id: 4097, price_decimals: 4, size_decimals: 2, min_base: 5.0, min_quote: 10.0, mmf: 0.05, liq_fee: 0.01 }
}

fn venue() -> LighterVenue {
    let mut v = LighterVenue::new(VenueId::Hedge, conf(), reqwest::Client::new(), 1.0, LighterOptions { signer_lib: PathBuf::from("/nonexistent") });
    v.timing.send_timeout = 3.0;
    v
}

fn info(status: &str, fb: f64, fq: f64) -> TerminalInfo {
    TerminalInfo { status: status.to_string(), filled_base: fb, filled_quote: fq, avg_px: if fb > 0.0 { Some(fq / fb) } else { None } }
}

/// What the fake SDK's `create_order` does.
#[allow(clippy::large_enum_variant)]
#[derive(Clone)]
enum Create {
    Fail(SdkError),
    Ret(Option<RespSendTx>, Option<String>),
    /// sleep (never returns within the venue's bound)
    Hang,
    /// the stream settles the order before the HTTP response arrives, then 200/200
    SettleFirst(Rc<AccountOrdersShared>, Box<TerminalInfo>),
}

struct FakeSdk {
    create: RefCell<VecDeque<Create>>,
    created: RefCell<Vec<CreateOrderArgs>>,
    acked: RefCell<Vec<i64>>,
    refreshes: Cell<u32>,
    refresh_hangs: Cell<bool>,
    margin_hangs: Cell<bool>,
    margin_ret: RefCell<Option<(Option<RespSendTx>, Option<String>)>>,
    lev_ret: RefCell<Option<(Option<RespSendTx>, Option<String>)>>,
    lev_calls: RefCell<Vec<(i32, i32, u32)>>,
    roots: Cell<u32>,
    root_fails: Cell<bool>,
}

impl FakeSdk {
    fn new(script: Vec<Create>) -> Rc<Self> {
        Rc::new(FakeSdk {
            create: RefCell::new(script.into()),
            created: RefCell::new(Vec::new()),
            acked: RefCell::new(Vec::new()),
            refreshes: Cell::new(0),
            refresh_hangs: Cell::new(false),
            margin_hangs: Cell::new(false),
            margin_ret: RefCell::new(None),
            lev_ret: RefCell::new(None),
            lev_calls: RefCell::new(Vec::new()),
            roots: Cell::new(0),
            root_fails: Cell::new(false),
        })
    }
}

fn ok200() -> Option<RespSendTx> {
    Some(RespSendTx::with_code(200, None))
}

#[async_trait(?Send)]
impl LighterSdk for FakeSdk {
    async fn create_order(&self, args: CreateOrderArgs) -> Result<TxTriple, SdkError> {
        self.created.borrow_mut().push(args.clone());
        let step = self.create.borrow_mut().pop_front().unwrap_or(Create::Fail(SdkError::other("AssertionError", "must not sign or send")));
        match step {
            Create::Fail(e) => Err(e),
            Create::Ret(r, e) => Ok((None, r, e)),
            Create::Hang => {
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok((None, ok200(), None))
            }
            Create::SettleFirst(feed, i) => {
                feed.resolve(args.client_order_index, *i);
                Ok((None, ok200(), None))
            }
        }
    }
    async fn update_leverage(&self, market_index: i32, margin_mode: i32, leverage: u32) -> Result<TxTriple, SdkError> {
        self.lev_calls.borrow_mut().push((market_index, margin_mode, leverage));
        let (r, e) = self.lev_ret.borrow().clone().unwrap_or((ok200(), None));
        Ok((None, r, e))
    }
    async fn update_margin(&self, _m: i32, _usd: f64, _d: i32) -> Result<TxTriple, SdkError> {
        if self.margin_hangs.get() {
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        let (r, e) = self.margin_ret.borrow().clone().unwrap_or((ok200(), None));
        Ok((None, r, e))
    }
    fn acknowledge_failure(&self, api_key_index: i64) {
        self.acked.borrow_mut().push(api_key_index);
    }
    async fn hard_refresh_nonce(&self, _api_key_index: i64) -> Result<(), SdkError> {
        self.refreshes.set(self.refreshes.get() + 1);
        if self.refresh_hangs.get() {
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        Ok(())
    }
    async fn root_status(&self) -> Result<(), SdkError> {
        self.roots.set(self.roots.get() + 1);
        if self.root_fails.get() {
            return Err(SdkError::other("ClientConnectorError", "boom"));
        }
        Ok(())
    }
    fn create_auth_token(&self, _api_key_index: i64) -> Result<String, String> {
        Ok("tok".to_string())
    }
    async fn close(&self) {}
}

/// A ready feed installed on the venue.
fn ready_feed(v: &LighterVenue) -> Rc<AccountOrdersShared> {
    let f = AccountOrdersShared::new();
    f.ready.set();
    v.install_orders_feed(Some(Rc::clone(&f)));
    f
}

// ---------------------------------------------------------------------------------------------
// integer scaling (ties-to-even) and px_round
// ---------------------------------------------------------------------------------------------

#[test]
fn base_amount_and_price_round_half_even_like_python() {
    // (qty, limit_px, expected base_amount, expected price) with sz_dec 2 / px_dec 4 — CPython int(round(x*10**d))
    let cases: [(f64, f64, i64, i32); 7] = [
        (0.125, 1.23455, 12, 12346),
        (0.135, 1.54325, 14, 15432),
        (0.145, 2.00005, 14, 20000),
        (5.005, 1.6153, 500, 16153),
        (12.345, 0.00005, 1234, 0),
        (100.255, 1.99995, 10026, 20000),
        (33.3, 1.23445, 3330, 12344),
    ];
    run_paused(async {
        for (qty, px, base, price) in cases {
            let v = venue();
            v.set_market(tkn_market());
            let sdk = FakeSdk::new(vec![Create::Ret(ok200(), None)]);
            v.set_sdk(sdk.clone());
            let res = v.send_taker(true, qty, px, false).await.expect("send");
            assert_eq!(res.status, "sent-unconfirmed");
            let a = sdk.created.borrow()[0].clone();
            assert_eq!((a.base_amount, a.price), (base, price), "qty={qty} px={px}");
            assert_eq!(a.market_index, 4097);
            assert!(!a.is_ask);
            assert_eq!((a.order_type, a.time_in_force, a.trigger_price, a.order_expiry), (1, 0, 0, 0));
            assert_eq!((a.nonce, a.api_key_index), (-1, 255), "managed nonce defaults");
        }
    });
}

#[test]
fn px_round_matches_python_grid() {
    let v = venue();
    v.set_market(tkn_market());
    let cases: [(f64, bool, f64); 14] = [
        (1.54321, true, 1.5433),
        (1.54321, false, 1.5432),
        (1.5432, true, 1.5432),
        (1.5432, false, 1.5432),
        (1.54320000001, true, 1.5433),
        (1.54320000001, false, 1.5432),
        (1.543199999, true, 1.5432),
        (1.543199999, false, 1.5431),
        (2.0, true, 2.0),
        (2.0, false, 2.0),
        (0.1 + 0.2, true, 0.3),
        (0.1 + 0.2, false, 0.3),
        (1.23456789, true, 1.2346),
        (1.23456789, false, 1.2345),
    ];
    for (px, up, want) in cases {
        assert_eq!(v.px_round(px, up).to_bits(), want.to_bits(), "px_round({px}, {up})");
    }
}

#[test]
fn metadata_defaults_before_load_market() {
    let v = venue();
    assert_eq!((v.size_decimals(), v.min_base(), v.min_quote(), v.market_id(), v.price_decimals()), (4, 0.0, 10.0, -1, 2));
    assert_eq!(v.leverage_pending(), None);
}

#[test]
fn usdc_amount_truncates_like_int() {
    // CPython int(u * 1e6)
    for (u, want) in [(12.34, 12_340_000), (1.005, 1_004_999), (0.29, 290_000), (100.01, 100_010_000), (19.99, 19_990_000)] {
        assert_eq!(usdc_amount_units(u), want, "{u}");
    }
}

// ---------------------------------------------------------------------------------------------
// account-orders stream state
// ---------------------------------------------------------------------------------------------

#[test]
fn terminal_cache_evicts_by_first_insertion() {
    let mut c = TerminalCache::default();
    for coi in 0..512 {
        c.insert(coi, info("filled", 1.0, 2.0));
    }
    // re-resolving coi 0 keeps its (oldest) position (Q11)
    c.insert(0, info("canceled", 0.0, 0.0));
    assert_eq!(c.len(), 512);
    c.insert(512, info("filled", 1.0, 2.0));
    assert_eq!(c.len(), 512);
    assert!(!c.contains(0), "oldest insertion evicted although it was updated last");
    assert!(c.contains(1) && c.contains(512));
    assert_eq!(c.order().first(), Some(&1));
}

#[test]
fn handle_orders_parse_split() {
    run_paused(async {
        let f = AccountOrdersShared::new();
        let msg = json!({"type": "update/account_orders", "orders": {"4097": [
            {"status": "open", "client_order_index": 1, "filled_base_amount": "1", "filled_quote_amount": "2"},
            {"status": "filled", "client_order_index": null, "filled_base_amount": "1"},
            {"status": "filled", "client_order_index": "12.0", "filled_base_amount": "1"},
            {"status": "canceled-too-much-slippage", "client_order_index": 7, "filled_base_amount": "2.5", "filled_quote_amount": "4.0"},
            {"status": "filled", "client_order_index": "8", "filled_base_amount": "", "filled_quote_amount": "0"},
            {"client_order_index": 9},
            {"status": null, "client_order_index": 10.9}
        ], "1": null}});
        f.handle_orders(&msg).expect("parse");
        assert_eq!(f.late_settlement(1), None);
        assert_eq!(f.late_settlement(7), Some(info("canceled-too-much-slippage", 2.5, 4.0)));
        assert_eq!(f.late_settlement(7).and_then(|i| i.avg_px), Some(1.6));
        assert_eq!(f.late_settlement(8), Some(TerminalInfo { status: "filled".into(), filled_base: 0.0, filled_quote: 0.0, avg_px: None }));
        // missing status -> "" is terminal (Q8); null status -> "None"; float coi truncates
        assert_eq!(f.late_settlement(9).map(|i| i.status), Some(String::new()));
        assert_eq!(f.late_settlement(10).map(|i| i.status), Some("None".to_string()));
        assert_eq!(f.terminal.borrow().len(), 4);
        // a bad amount drops the socket
        let bad = json!({"orders": {"4097": [{"status": "filled", "client_order_index": 11, "filled_base_amount": "abc"}]}});
        assert!(f.handle_orders(&bad).is_err());
        // orders missing / null -> nothing
        f.handle_orders(&json!({"type": "update/account_orders"})).expect("no orders");
    });
}

#[test]
fn watch_before_and_after_resolve() {
    run_paused(async {
        let f = AccountOrdersShared::new();
        // result before await
        let w = f.watch(5);
        f.resolve(5, info("filled", 1.0, 1.5));
        match w {
            Watch::Pending(rx) => assert_eq!(rx.await.expect("resolved").status, "filled"),
            Watch::Ready(_) => panic!("not terminal yet"),
        }
        assert!(f.pending.borrow().is_empty());
        // already terminal: resolved at once, not put in pending
        match f.watch(5) {
            Watch::Ready(i) => assert_eq!(i.filled_base, 1.0),
            Watch::Pending(_) => panic!("must be ready"),
        }
        assert!(f.pending.borrow().is_empty());
        let _w = f.watch(6);
        assert_eq!(f.pending.borrow().len(), 1);
        f.unwatch(6);
        assert!(f.pending.borrow().is_empty());
        assert!(f.last_activity.get() > 0.0);
    });
}

// ---- fake websocket server (test_lighter_auth_refresh.py FakeWS) ----

struct FakeWs {
    rx: tokio::sync::mpsc::UnboundedReceiver<String>,
    tx: tokio::sync::mpsc::UnboundedSender<String>,
    sent: Rc<RefCell<Vec<String>>>,
}

#[async_trait(?Send)]
impl WsTransport for FakeWs {
    async fn send(&mut self, text: String) -> Result<(), FeedError> {
        let v: Value = serde_json::from_str(&text).map_err(|e| FeedError(e.to_string()))?;
        if v.get("type").and_then(|t| t.as_str()) == Some("subscribe") {
            let _ = self.tx.send(json!({"type": "subscribed/account_orders"}).to_string());
        }
        self.sent.borrow_mut().push(text);
        Ok(())
    }
    async fn recv(&mut self) -> Result<WsRecv, FeedError> {
        match self.rx.recv().await {
            Some(t) => Ok(WsRecv::Text(t)),
            None => Ok(WsRecv::ClosedOk),
        }
    }
    async fn close(&mut self) {}
}

#[derive(Default)]
struct FakeConnector {
    conns: RefCell<Vec<tokio::sync::mpsc::UnboundedSender<String>>>,
    sent: Rc<RefCell<Vec<String>>>,
}

impl FakeConnector {
    fn settle(&self, coi: i64) {
        let frame = json!({"type": "update/account_orders", "orders": {"4097": [
            {"status": "canceled-too-much-slippage", "client_order_index": coi, "filled_base_amount": "0", "filled_quote_amount": "0"}]}});
        if let Some(tx) = self.conns.borrow().last() {
            let _ = tx.send(frame.to_string());
        }
    }
}

#[async_trait(?Send)]
impl WsConnector for FakeConnector {
    async fn connect(&self, _url: &str) -> Result<Box<dyn WsTransport>, FeedError> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let _ = tx.send(json!({"type": "connected"}).to_string());
        self.conns.borrow_mut().push(tx.clone());
        Ok(Box::new(FakeWs { rx, tx, sent: Rc::clone(&self.sent) }))
    }
}

/// `_run(scenario, refresh_sec, idle_sec)` of test_lighter_auth_refresh.py (REFRESH_POLL_SEC = 0.02).
async fn with_feed<S, Fut, T>(refresh: f64, idle: f64, scenario: S) -> T
where
    S: FnOnce(Rc<AccountOrdersShared>, Rc<FakeConnector>) -> Fut,
    Fut: Future<Output = T>,
{
    let conn = Rc::new(FakeConnector::default());
    let shared = AccountOrdersShared::new();
    let feed = AccountOrdersFeed {
        name: "LIGHTER".to_string(),
        ws_url: "wss://x".to_string(),
        market_id: 4097,
        account_index: 1,
        token: Rc::new(|| Ok("tok".to_string())),
        shared: Rc::clone(&shared),
        connector: conn.clone(),
        timing: AccountFeedTiming { auth_refresh_sec: refresh, refresh_idle_sec: idle, refresh_poll_sec: 0.02 },
        backoff: Default::default(),
    };
    let stop = entropy_arb_rs::sync::Event::new();
    let task = tokio::task::spawn_local(feed.run(Rc::clone(&stop)));
    assert!(shared.ready.wait_timeout(1.0).await, "stream never became ready");
    let out = scenario(Rc::clone(&shared), Rc::clone(&conn)).await;
    stop.set();
    task.abort();
    let _ = task.await;
    out
}

#[test]
fn refresh_does_not_fire_on_our_own_settlement() {
    run_paused(async {
        let (n, ready) = with_feed(0.2, 5.0, |feed, conns| async move {
            feed.last_activity.set(clock::now()); // an order of ours just ran
            tokio::time::sleep(Duration::from_secs_f64(0.4)).await; // refresh due, but we were busy
            let w = feed.watch(7);
            conns.settle(7);
            match w {
                Watch::Pending(rx) => {
                    tokio::time::timeout(Duration::from_secs(1), rx).await.expect("settled in time").expect("resolved");
                }
                Watch::Ready(_) => panic!("not terminal yet"),
            }
            tokio::time::sleep(Duration::from_secs_f64(0.1)).await;
            (conns.conns.borrow().len(), feed.ready.is_set())
        })
        .await;
        assert_eq!(n, 1, "the stream reconnected right on our own settlement");
        assert!(ready, "a chase sent now would wait for the new socket");
        let sent = msgs();
        assert!(sent.iter().any(|m| m == "[LIGHTER] account orders stream ready"), "{sent:?}");
    });
}

#[test]
fn refresh_runs_on_a_timer_when_idle() {
    run_paused(async {
        let n = with_feed(0.2, 0.1, |feed, conns| async move {
            let t_end = clock::now() + 1.5;
            while conns.conns.borrow().len() < 2 && clock::now() < t_end {
                tokio::time::sleep(Duration::from_secs_f64(0.02)).await;
            }
            assert!(feed.ready.wait_timeout(1.0).await);
            conns.conns.borrow().len()
        })
        .await;
        assert!(n >= 2, "no refresh without messages");
        assert!(msgs().iter().any(|m| m == "[LIGHTER] refreshing account ws auth"));
    });
}

/// 11-09 review: a planned auth refresh opens and subscribes the new socket BEFORE letting the old one go,
/// so the stream never reports "not ready" (a hedge sent in that window used to wait or fail STREAM_DOWN),
/// and an order settled on the OLD socket during the handover is still delivered.
#[test]
fn refresh_hands_over_without_a_not_ready_gap() {
    run_paused(async {
        let (n, always_ready) = with_feed(0.2, 0.05, |feed, conns| async move {
            let mut always_ready = true;
            let t_end = clock::now() + 1.5;
            while clock::now() < t_end {
                always_ready &= feed.ready.is_set();
                tokio::time::sleep(Duration::from_secs_f64(0.005)).await;
            }
            (conns.conns.borrow().len(), always_ready)
        })
        .await;
        assert!(n >= 3, "several refreshes ran: {n}");
        assert!(always_ready, "ready was cleared during a planned refresh");
        assert!(!msgs().iter().any(|m| m.contains("handover failed")), "{:?}", msgs());
    });
}

#[test]
fn refresh_waits_for_a_pending_order() {
    run_paused(async {
        let (n, ready) = with_feed(0.05, 0.05, |feed, conns| async move {
            let _w = feed.watch(9); // in flight, never settled here
            tokio::time::sleep(Duration::from_secs_f64(0.5)).await;
            (conns.conns.borrow().len(), feed.ready.is_set())
        })
        .await;
        assert!(n == 1 && ready);
    });
}

#[test]
fn subscribe_frame_is_python_json_dumps() {
    assert_eq!(
        AccountOrdersFeed::subscribe_frame(4097, 281474976, "1762300600:281474976:4:ab"),
        r#"{"type": "subscribe", "channel": "account_orders/4097/281474976", "auth": "1762300600:281474976:4:ab"}"#
    );
}

#[test]
fn feed_error_logs_and_backs_off() {
    struct Refuse(Cell<u32>);
    #[async_trait(?Send)]
    impl WsConnector for Refuse {
        async fn connect(&self, _url: &str) -> Result<Box<dyn WsTransport>, FeedError> {
            self.0.set(self.0.get() + 1);
            Err(FeedError("connection refused".to_string()))
        }
    }
    run_paused(async {
        let conn = Rc::new(Refuse(Cell::new(0)));
        let shared = AccountOrdersShared::new();
        let feed = AccountOrdersFeed {
            name: "LIGHTER".to_string(),
            ws_url: "wss://x".to_string(),
            market_id: 4097,
            account_index: 1,
            token: Rc::new(|| Ok("tok".to_string())),
            shared,
            connector: conn.clone(),
            timing: AccountFeedTiming::default(),
            backoff: Default::default(),
        };
        let stop = entropy_arb_rs::sync::Event::new();
        let task = tokio::task::spawn_local(feed.run(Rc::clone(&stop)));
        // backoff 1, 2, 4 -> 4 attempts within 7.5 s
        tokio::time::sleep(Duration::from_secs_f64(7.5)).await;
        stop.set();
        task.abort();
        let _ = task.await;
        assert_eq!(conn.0.get(), 4);
        let m = msgs();
        assert_eq!(m[0], "[LIGHTER] account ws error: connection refused — retry in 1s");
        assert_eq!(m[1], "[LIGHTER] account ws error: connection refused — retry in 2s");
        assert_eq!(m[2], "[LIGHTER] account ws error: connection refused — retry in 4s");
    });
}

// ---------------------------------------------------------------------------------------------
// send_taker decision table
// ---------------------------------------------------------------------------------------------

#[test]
fn send_refuses_while_the_settlement_stream_is_down() {
    // test_review_unknown.py:100
    run_paused(async {
        let mut v = venue();
        v.timing.stream_wait = 0.05;
        v.set_market(tkn_market());
        let sdk = FakeSdk::new(vec![]);
        v.set_sdk(sdk.clone());
        v.install_orders_feed(Some(AccountOrdersShared::new())); // not ready
        v.set_coi(100);
        let res = v.send_taker(true, 1.0, 1.0, false).await.expect("send");
        assert_eq!(res.status, "send-failed");
        assert_eq!(res.err.as_deref(), Some("STREAM_DOWN: account orders stream not ready"));
        assert!(!res.unresolved && res.coi.is_none() && res.avg_px.is_none() && res.filled_base == 0.0);
        assert!(sdk.created.borrow().is_empty(), "must not sign or send");
        assert_eq!(v.next_coi(), 101, "no coi consumed");
        assert!(!v.ready_to_trade());
    });
}

#[test]
fn row_a_rate_limit_gives_the_nonce_back_locally() {
    // test_review_group3.py:163
    run_paused(async {
        let v = venue();
        v.set_market(tkn_market());
        let sdk = FakeSdk::new(vec![Create::Fail(SdkError::other("E429", "(429) Too Many Requests"))]);
        v.set_sdk(sdk.clone());
        v.set_coi(1);
        let res = v.send_taker(true, 5.0, 2.0, false).await.expect("send");
        assert_eq!(res.err.as_deref(), Some("RATE_LIMITED: E429: (429) Too Many Requests"));
        assert_eq!((res.status.as_str(), res.unresolved, res.coi), ("send-failed", false, Some(2)));
        assert_eq!(*sdk.acked.borrow(), vec![4]);
        assert_eq!(sdk.refreshes.get(), 0, "no REST resync after a definite rejection");
        // ApiException 405 (status attribute) on a live feed: waiter removed
        let f = ready_feed(&v);
        let api = ApiException { class: "ApiException".into(), status: 405, reason: "Method Not Allowed".into(), body: String::new(), headers: None };
        let sdk = FakeSdk::new(vec![Create::Fail(SdkError::Api(api))]);
        v.set_sdk(sdk.clone());
        let res = v.send_taker(false, 5.0, 2.0, true).await.expect("send");
        assert_eq!(res.err.as_deref(), Some("RATE_LIMITED: ApiException: (405)\nReason: Method Not Allowed\n"));
        assert!(f.pending.borrow().is_empty());
        assert!(sdk.created.borrow()[0].is_ask && sdk.created.borrow()[0].reduce_only);
    });
}

#[test]
fn row_b_other_4xx_rolls_back_without_prefix() {
    run_paused(async {
        let v = venue();
        v.set_market(tkn_market());
        let f = ready_feed(&v);
        let api = ApiException { class: "ForbiddenException".into(), status: 403, reason: "Forbidden".into(), body: "no".into(), headers: None };
        let sdk = FakeSdk::new(vec![Create::Fail(SdkError::Api(api))]);
        v.set_sdk(sdk.clone());
        let res = v.send_taker(true, 5.0, 2.0, false).await.expect("send");
        assert_eq!(res.err.as_deref(), Some("ForbiddenException: (403)\nReason: Forbidden\nHTTP response body: no\n"));
        assert_eq!(*sdk.acked.borrow(), vec![4]);
        assert!(f.pending.borrow().is_empty());
    });
}

#[test]
fn row_c_timeout_waits_on_the_stream_then_resyncs() {
    run_paused(async {
        let v = venue();
        v.set_market(tkn_market());
        let f = ready_feed(&v);
        let sdk = FakeSdk::new(vec![Create::Hang, Create::Hang]);
        v.set_sdk(sdk.clone());
        v.set_coi(10);
        let t0 = clock::now();
        let res = v.send_taker(true, 5.0, 2.0, false).await.expect("send");
        // 3 s send bound + 1 s settle wait (settle_timeout of this venue)
        assert!((clock::now() - t0 - 4.0).abs() < 1e-6, "{}", clock::now() - t0);
        assert_eq!((res.status.as_str(), res.unresolved, res.coi, res.err.as_deref()), ("unknown", true, Some(11), None));
        assert_eq!(sdk.refreshes.get(), 1);
        assert!(sdk.acked.borrow().is_empty());
        assert!(f.pending.borrow().is_empty());
        assert!(msgs().iter().any(|m| m == "[LIGHTER] send outcome unknown (TimeoutError: ) — waiting on account stream"));
        // the stream answers during the settle wait: its outcome wins, resync still runs
        let f2 = Rc::clone(&f);
        tokio::task::spawn_local(async move {
            tokio::time::sleep(Duration::from_secs_f64(3.5)).await;
            f2.resolve(12, info("filled", 5.0, 10.5));
        });
        let res = v.send_taker(true, 5.0, 2.0, false).await.expect("send");
        assert_eq!((res.status.as_str(), res.filled_base, res.avg_px, res.unresolved, res.coi), ("filled", 5.0, Some(2.1), false, Some(12)));
        assert_eq!(sdk.refreshes.get(), 2);
    });
}

#[test]
fn row_c_server_error_is_unknown() {
    run_paused(async {
        let v = venue();
        v.set_market(tkn_market());
        let _f = ready_feed(&v);
        let api = ApiException { class: "ServiceException".into(), status: 502, reason: "Bad Gateway".into(), body: String::new(), headers: None };
        let sdk = FakeSdk::new(vec![Create::Fail(SdkError::Api(api))]);
        v.set_sdk(sdk.clone());
        let res = v.send_taker(true, 5.0, 2.0, false).await.expect("send");
        assert_eq!((res.status.as_str(), res.unresolved), ("unknown", true));
        assert_eq!(sdk.refreshes.get(), 1);
        assert!(sdk.acked.borrow().is_empty());
    });
}

#[test]
fn row_e_error_responses() {
    run_paused(async {
        let v = venue();
        v.set_market(tkn_market());
        let f = ready_feed(&v);
        let sdk = FakeSdk::new(vec![
            Create::Ret(None, Some("HTTP response body: code=21104 message='invalid nonce' additional_properties={}".into())),
            Create::Ret(Some(RespSendTx::with_code(21500, Some("too many orders"))), None),
            Create::Ret(None, Some("code=21405 something".into())),
            // code 0 is "200" for the venue -> row F
            Create::Ret(Some(RespSendTx::with_code(0, None)), None),
        ]);
        v.set_sdk(sdk.clone());
        let r1 = v.send_taker(true, 5.0, 2.0, false).await.expect("send");
        assert_eq!(r1.err.as_deref(), Some("HTTP response body: code=21104 message='invalid nonce' additional_properties={}"));
        assert_eq!(sdk.refreshes.get(), 1, "nonce in the message -> resync");
        let r2 = v.send_taker(true, 5.0, 2.0, false).await.expect("send");
        assert_eq!(r2.err.as_deref(), Some("tx rejected code=21500 msg=too many orders"));
        let r3 = v.send_taker(true, 5.0, 2.0, false).await.expect("send");
        // PY-QUIRK Q1: a bare "405" anywhere is RATE_LIMITED
        assert_eq!(r3.err.as_deref(), Some("RATE_LIMITED: code=21405 something"));
        assert_eq!(sdk.refreshes.get(), 1);
        assert!(sdk.acked.borrow().is_empty(), "the venue does not roll back on an error response");
        assert!(f.pending.borrow().is_empty());
        let r4 = v.send_taker(true, 5.0, 2.0, false).await.expect("send");
        assert_eq!((r4.status.as_str(), r4.unresolved), ("timeout", true));
    });
}

#[test]
fn row_f_settles_before_the_response_and_times_out() {
    run_paused(async {
        let v = venue();
        v.set_market(tkn_market());
        let f = ready_feed(&v);
        v.set_coi(1_762_300_000_000);
        let sdk = FakeSdk::new(vec![Create::SettleFirst(Rc::clone(&f), Box::new(info("canceled-too-much-slippage", 2.0, 3.1))), Create::Ret(ok200(), None)]);
        v.set_sdk(sdk.clone());
        let r = v.send_taker(true, 5.0, 2.0, false).await.expect("send");
        assert_eq!((r.status.as_str(), r.filled_base, r.avg_px, r.err.as_deref(), r.unresolved, r.coi), ("canceled-too-much-slippage", 2.0, Some(1.55), None, false, Some(1_762_300_000_001)));
        // no settlement: timeout after settle_timeout, unwatched, unresolved
        let r = v.send_taker(true, 5.0, 2.0, false).await.expect("send");
        assert_eq!((r.status.as_str(), r.unresolved, r.coi), ("timeout", true, Some(1_762_300_000_002)));
        assert!(f.pending.borrow().is_empty());
        assert!(msgs().iter().any(|m| m == "[LIGHTER] no settle confirmation for coi 1762300000002 in 1.0s"));
        // the late settlement is still visible to the engine
        f.resolve(1_762_300_000_002, info("filled", 5.0, 10.0));
        assert_eq!(v.late_settlement(1_762_300_000_002).map(|i| i.status), Some("filled".to_string()));
        assert_eq!(v.late_settlement(1_762_300_000_001).map(|i| i.filled_base), Some(2.0), "never consumed (CL-2)");
    });
}

#[test]
fn send_without_signer_raises() {
    run_paused(async {
        let v = venue();
        let e = v.send_taker(true, 1.0, 1.0, false).await.expect_err("assert");
        assert_eq!(e.class, "AssertionError");
    });
}

// ---------------------------------------------------------------------------------------------
// nonce repair, leverage, margin, keep-warm
// ---------------------------------------------------------------------------------------------

#[test]
fn nonce_resync_is_bounded() {
    // test_engine_review.py:213
    run_paused(async {
        let mut v = venue();
        v.timing.nonce_resync_timeout = 0.2;
        let sdk = FakeSdk::new(vec![]);
        sdk.refresh_hangs.set(true);
        v.set_sdk(sdk.clone());
        let t0 = clock::now();
        v.resync_nonce().await;
        assert!(clock::now() - t0 < 2.0);
        assert_eq!(msgs(), vec!["[LIGHTER] nonce resync failed: TimeoutError()".to_string()]);
    });
}

#[test]
fn margin_tx_timeout_resyncs_the_nonce_once() {
    // test_engine_review.py:413
    run_paused(async {
        let mut v = venue();
        v.timing.leverage_margin_timeout = 0.2;
        v.set_market(tkn_market());
        let sdk = FakeSdk::new(vec![]);
        sdk.margin_hangs.set(true);
        v.set_sdk(sdk.clone());
        let e = v.add_isolated_margin(1.0).await.expect_err("timeout");
        assert_eq!(e.py_repr(), "TimeoutError()");
        assert_eq!(sdk.refreshes.get(), 1);
    });
}

#[test]
fn margin_and_leverage_success_and_rejection() {
    run_paused(async {
        let v = venue();
        v.set_market(tkn_market());
        let sdk = FakeSdk::new(vec![]);
        v.set_sdk(sdk.clone());
        v.add_isolated_margin(12.345).await.expect("topup");
        v.set_leverage(3).await.expect("leverage");
        assert_eq!(*sdk.lev_calls.borrow(), vec![(4097, 1, 3)]);
        assert_eq!(msgs(), vec!["[LIGHTER] isolated margin +$12.35 on market 4097".to_string(), "[LIGHTER] leverage set: 3x isolated".to_string()]);
        *sdk.margin_ret.borrow_mut() = Some((None, Some("invalid nonce".to_string())));
        let e = v.add_isolated_margin(5.0).await.expect_err("rejected");
        assert_eq!((e.class.as_str(), e.msg.as_str()), ("RuntimeError", "[LIGHTER] update_margin failed: invalid nonce"));
        assert_eq!(sdk.refreshes.get(), 1);
        *sdk.lev_ret.borrow_mut() = Some((Some(RespSendTx::with_code(21000, Some("bad leverage"))), None));
        let e = v.set_leverage(3).await.expect_err("rejected");
        assert_eq!(e.msg, "[LIGHTER] update_leverage failed: bad leverage");
        assert_eq!(sdk.refreshes.get(), 1);
    });
}

#[test]
fn keep_warm_pings_through_the_order_client() {
    // test_review_group3.py:205
    run_paused(async {
        let v = venue();
        v.warm_http().await; // no signer: no-op
        let sdk = FakeSdk::new(vec![]);
        v.set_sdk(sdk.clone());
        v.warm_http().await;
        v.warm_http().await;
        assert_eq!(sdk.roots.get(), 2);
        sdk.root_fails.set(true);
        v.warm_http().await; // swallowed at DEBUG
        assert!(msgs().is_empty());
    });
}

#[test]
fn managed_nonce_decorator() {
    run_paused(async {
        let nm = NonceManager::new(1, 4);
        let fetches = Cell::new(0);
        let fetch = || {
            fetches.set(fetches.get() + 1);
            async { Ok::<i64, SdkError>(100) }
        };
        // lazy fetch: server 100 -> first tx uses 100
        let seen = Cell::new(0);
        let r = with_managed_nonce(&nm, fetch, |n, k| {
            seen.set(n);
            assert_eq!(k, 4);
            async { Ok((None, ok200(), None)) }
        })
        .await
        .expect("ok");
        assert!(r.2.is_none());
        assert_eq!((seen.get(), nm.get(4), fetches.get()), (100, Some(100), 1));
        // code != 200 -> -1
        with_managed_nonce(&nm, fetch, |_, _| async { Ok((None, Some(RespSendTx::with_code(21000, None)), None)) }).await.expect("ok");
        assert_eq!(nm.get(4), Some(100));
        // sign error (ret None, err) -> -1
        with_managed_nonce(&nm, fetch, |_, _| async { Ok((None, None, Some("bad".to_string()))) }).await.expect("ok");
        assert_eq!(nm.get(4), Some(100));
        // missing code (model_construct: None) -> SDK counts it as failed
        let resp = RespSendTx::from_dict(&json!({"tx_hash": "x"}));
        assert!(resp.sdk_code_failed() && !resp.venue_code_failed());
        // 400 invalid nonce -> hard refresh (server - 1), returned as trim_exc(str(e))
        let bad = ApiException {
            class: "BadRequestException".into(),
            status: 400,
            reason: "Bad Request".into(),
            body: "code=21104 message='invalid nonce' additional_properties={}".into(),
            headers: Some("<CIMultiDictProxy('content-type': 'application/json')>".into()),
        };
        let b2 = bad.clone();
        let r = with_managed_nonce(&nm, fetch, move |_, _| async move { Err(SdkError::Api(b2)) }).await.expect("handled");
        assert_eq!(r.2.as_deref(), Some("HTTP response body: code=21104 message='invalid nonce' additional_properties={}"));
        assert_eq!((nm.get(4), fetches.get()), (Some(99), 2));
        // 400 other -> -1
        let mut other = bad.clone();
        other.body = "code=21120 message='invalid signature' additional_properties={}".into();
        with_managed_nonce(&nm, fetch, move |_, _| async move { Err(SdkError::Api(other)) }).await.expect("handled");
        assert_eq!(nm.get(4), Some(99));
        // 429 / timeout propagate without touching the nonce
        let e = with_managed_nonce(&nm, fetch, |_, _| async { Err::<TxTriple, _>(SdkError::Timeout) }).await.expect_err("raised");
        assert_eq!(e, SdkError::Timeout);
        assert_eq!(nm.get(4), Some(100));
        nm.acknowledge_failure(4);
        assert_eq!(nm.get(4), Some(99));
        nm.acknowledge_failure(7); // unknown key: no-op
        assert_eq!(nm.get(7), None);
    });
}

// ---------------------------------------------------------------------------------------------
// SDK HTTP layer
// ---------------------------------------------------------------------------------------------

#[test]
fn sdk_exception_text_matches_python() {
    // python: str(BadRequestException(status=400, reason="Bad Request", data=ResultCode(...)))
    let d = json!({"code": 21120, "message": "invalid nonce", "extra": [1, 2.5, null, true]});
    let e = sdk_classify(400, "Bad Request", None, Some("application/json"), d.to_string().as_bytes(), SdkModel::RespSendTx).expect_err("400");
    assert_eq!(
        e.py_str(),
        "(400)\nReason: Bad Request\nHTTP response body: code=21120 message='invalid nonce' additional_properties={'extra': [1, 2.5, None, True]}\n"
    );
    assert_eq!(e.py_repr(), "BadRequestException()");
    assert_eq!(trim_exc(&e.py_str()), "HTTP response body: code=21120 message='invalid nonce' additional_properties={'extra': [1, 2.5, None, True]}");
    // untyped status: raw body
    let e = sdk_classify(429, "Too Many Requests", None, Some("text/plain"), b"rate limited\n", SdkModel::RespSendTx).expect_err("429");
    assert_eq!(e.type_and_msg(), "ApiException: (429)\nReason: Too Many Requests\nHTTP response body: rate limited\n\n");
    assert_eq!(e.status(), Some(429));
    let e = sdk_classify(503, "Service Unavailable", Some("<CIMultiDictProxy()>".into()), None, b"", SdkModel::RespSendTx).expect_err("5xx");
    assert_eq!(e.py_str(), "(503)\nReason: Service Unavailable\nHTTP response headers: <CIMultiDictProxy()>\n");
    assert_eq!(e.class(), "ServiceException");
    // 200 bodies
    let ok = sdk_classify(200, "OK", None, Some("application/json"), br#"{"code":200,"tx_hash":"0xab"}"#, SdkModel::RespSendTx).expect("200");
    assert_eq!(ok, Some(json!({"code": 200, "tx_hash": "0xab"})));
    assert_eq!(sdk_classify(200, "OK", None, Some("application/json"), b"null", SdkModel::RespSendTx).expect("null"), None);
    let e = sdk_classify(200, "OK", None, Some("text/html"), b"<html>", SdkModel::RespSendTx).expect_err("ctype");
    assert_eq!((e.status(), e.class()), (Some(0), "ApiException"));
    let e = sdk_classify(200, "OK", None, Some("application/json"), b"[1]", SdkModel::RespSendTx).expect_err("validation");
    assert_eq!((e.status(), e.class()), (None, "ValidationError"));
}

// ---------------------------------------------------------------------------------------------
// market load and account reads (fake REST)
// ---------------------------------------------------------------------------------------------

type Calls = RefCell<Vec<(String, Vec<(String, String)>)>>;

struct FakeRest {
    calls: Calls,
    books: Value,
    details: Value,
    account: Value,
}

#[async_trait(?Send)]
impl RestGet for FakeRest {
    async fn get(&self, url: &str, params: &[(&str, String)]) -> Result<Value, VenueError> {
        self.calls.borrow_mut().push((url.to_string(), params.iter().map(|(k, v)| (k.to_string(), v.clone())).collect()));
        if url.ends_with("/orderBooks") {
            Ok(self.books.clone())
        } else if url.ends_with("/orderBookDetails") {
            Ok(self.details.clone())
        } else {
            Ok(self.account.clone())
        }
    }
}

fn rest(details: Value, account: Value) -> Rc<FakeRest> {
    Rc::new(FakeRest {
        calls: RefCell::new(Vec::new()),
        books: json!({"order_books": [
            {"symbol": "ETH", "status": "active", "market_id": 0},
            {"symbol": "TKN", "status": "active", "market_id": 4097, "supported_price_decimals": 4, "supported_size_decimals": 2,
             "min_base_amount": "5.00", "min_quote_amount": "10"}]}),
        details,
        account,
    })
}

#[test]
fn refuses_to_start_without_a_maintenance_fraction() {
    // test_review_group3.py:49
    run_paused(async {
        let v = venue();
        let r = rest(json!({"order_book_details": [{"market_id": 4097}]}), Value::Null);
        v.set_rest(r.clone());
        let t0 = clock::now();
        let e = v.load_market().await.expect_err("refuses");
        assert_eq!(e.class, "RuntimeError");
        assert_eq!(e.msg, "[LIGHTER] margin fractions unavailable — refusing to start without them: RuntimeError('no maintenance_margin_fraction for market 4097')");
        assert!((clock::now() - t0 - 12.0).abs() < 1e-6, "sleeps 2+4+6 s");
        let calls = r.calls.borrow();
        assert_eq!(calls.len(), 4);
        assert_eq!(calls[0].0, "https://mainnet.zklighter.elliot.ai/api/v1/orderBooks");
        assert_eq!(calls[1].1, vec![("market_id".to_string(), "4097".to_string())]);
        let m = msgs();
        assert_eq!(m[0], "[LIGHTER] TKN market_id=4097 px_dec=4 sz_dec=2 min_base=5.00 min_quote=10 taker_fee=None");
        for (i, line) in m[1..].iter().enumerate() {
            assert_eq!(*line, format!("[LIGHTER] margin fractions read failed ({}/3): RuntimeError('no maintenance_margin_fraction for market 4097')", i + 1));
        }
        assert_eq!(m.len(), 4);
    });
}

#[test]
fn load_market_reads_metadata_and_fractions() {
    run_paused(async {
        let v = venue();
        v.set_rest(rest(json!({"order_book_details": [{"market_id": 1}, {"market_id": 4097, "maintenance_margin_fraction": 500, "liquidation_fee": "100"}]}), Value::Null));
        v.load_market().await.expect("load");
        assert_eq!(v.market(), Some(LighterMarket { market_id: 4097, price_decimals: 4, size_decimals: 2, min_base: 5.0, min_quote: 10.0, mmf: 0.05, liq_fee: 0.01 }));
        assert_eq!((v.size_decimals(), v.min_base(), v.min_quote()), (2, 5.0, 10.0));
        assert_eq!(msgs()[1], "[LIGHTER] margin: maintenance 0.0500, liquidation fee 0.0100");
        // not listed / inactive
        let v = venue();
        let mut r = FakeRest { calls: RefCell::new(Vec::new()), books: json!({"order_books": []}), details: Value::Null, account: Value::Null };
        v.set_rest(Rc::new(r));
        assert_eq!(v.load_market().await.expect_err("missing").msg, "[LIGHTER] TKN not found on mainnet");
        r = FakeRest { calls: RefCell::new(Vec::new()), books: json!({"order_books": [{"symbol": "TKN", "status": "frozen"}]}), details: Value::Null, account: Value::Null };
        v.set_rest(Rc::new(r));
        assert_eq!(v.load_market().await.expect_err("inactive").msg, "[LIGHTER] market status=frozen");
    });
}

#[test]
fn account_reads() {
    run_paused(async {
        let acct = json!({"accounts": [{"total_asset_value": "1100.5", "available_balance": "250.25", "positions": [
            {"market_id": 1, "sign": 1, "position": "3"},
            {"market_id": 4097, "sign": -1, "position": "0.00", "avg_entry_price": "1.6"}]}]});
        let v = venue();
        v.set_market(tkn_market());
        let r = rest(Value::Null, acct);
        v.set_rest(r.clone());
        let pos = v.fetch_position().await.expect("pos");
        assert_eq!(pos, 0.0);
        assert!(pos.is_sign_negative(), "-1 * 0.0 == -0.0 (Q-negzero)");
        assert_eq!(r.calls.borrow()[0].1, vec![("by".to_string(), "index".to_string()), ("value".to_string(), "1".to_string())]);
        assert_eq!(v.fetch_equity().await.expect("eq"), Some((1100.5, Some(250.25))));
        let snap = v.fetch_margin().await.expect("margin").expect("some");
        assert_eq!((snap.free, snap.equity, snap.leg.side, snap.leg.qty, snap.leg.mmr), (250.25, 1100.5, 0, 0.0, 0.05));
        assert_eq!(v.entry_px().await.expect("entry"), None, "position 0 -> no entry price");

        let acct = json!({"accounts": [{"total_asset_value": "1100.5", "available_balance": "250.25", "positions": [
            {"market_id": 4097, "sign": -1, "position": "120.50", "position_value": "193.0", "allocated_margin": "70", "unrealized_pnl": "-1.5",
             "liquidation_price": "2.2", "avg_entry_price": "1.6"}]}]});
        v.set_rest(rest(Value::Null, acct));
        assert_eq!(v.fetch_position().await.expect("pos"), -120.5);
        assert_eq!(v.entry_px().await.expect("entry"), Some(1.6));
        let snap = v.fetch_margin().await.expect("margin").expect("some");
        assert_eq!((snap.leg.side, snap.leg.qty, snap.leg.liq_px, snap.leg.equity), (-1, 120.5, Some(2.2), 68.5));

        v.set_rest(rest(Value::Null, json!({"accounts": []})));
        assert_eq!(v.fetch_position().await.expect_err("none").msg, "[LIGHTER] account not found");
        assert_eq!(v.fetch_margin().await.expect("none"), None);
        assert_eq!(v.fetch_equity().await.expect("none"), None);
        assert_eq!(v.entry_px().await.expect("none"), None);

        // no account index -> None without any request
        let mut c = conf();
        c.lighter_creds = None;
        let v = LighterVenue::new(VenueId::Hedge, c, reqwest::Client::new(), 5.0, LighterOptions { signer_lib: PathBuf::new() });
        let r = rest(Value::Null, Value::Null);
        v.set_rest(r.clone());
        assert_eq!(v.account().await.expect("none"), None);
        assert!(r.calls.borrow().is_empty());
    });
}

#[test]
fn shadow_start_tasks_has_no_account_stream() {
    run_paused(async {
        let v = venue();
        v.set_market(tkn_market());
        v.set_connector(Rc::new(FakeConnector::default()));
        let stop = entropy_arb_rs::sync::Event::new();
        let tasks = v.start_tasks(Rc::clone(&stop), Rc::new(|_| {}), false);
        assert_eq!(tasks.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(), vec!["book-hedge"]);
        assert!(v.orders_feed().is_none());
        assert!(v.sdk().is_none(), "SHADOW never loads the signer");
        v.book().borrow_mut().ready = true;
        assert!(v.ready_to_trade(), "public-only: ready follows the book feed");
        stop.set();
        for t in tasks {
            t.handle.abort();
        }
    });
}

#[test]
fn live_start_tasks_spawns_the_account_stream() {
    run_paused(async {
        let v = venue();
        v.set_market(tkn_market());
        let conn = Rc::new(FakeConnector::default());
        v.set_connector(conn.clone());
        v.set_sdk(FakeSdk::new(vec![]));
        let stop = entropy_arb_rs::sync::Event::new();
        let tasks = v.start_tasks(Rc::clone(&stop), Rc::new(|_| {}), true);
        assert_eq!(tasks.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(), vec!["book-hedge", "acct-hedge"]);
        let feed = v.orders_feed().expect("feed");
        assert!(feed.ready.wait_timeout(1.0).await);
        assert!(v.ready_to_trade());
        assert!(conn.sent.borrow().iter().any(|s| s == r#"{"type": "subscribe", "channel": "account_orders/4097/1", "auth": "tok"}"#));
        stop.set();
        for t in tasks {
            t.handle.abort();
        }
    });
}

// ---------------------------------------------------------------------------------------------
// FFI smoke test against the real Go signer (no network)
// ---------------------------------------------------------------------------------------------

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
mod ffi {
    use super::*;
    use entropy_arb_rs::venue::lighter::SignerClient;
    use entropy_arb_rs::venue::lighter_ffi::{platform_lib_name, resolve_lib_path, GoSigner};

    /// A throwaway key from `lighter.signer_client.create_api_key()` (never register it anywhere),
    /// passed in `LIGHTER_TEST_KEY`; the FFI tests skip without it.
    fn key() -> Option<String> {
        let k = std::env::var("LIGHTER_TEST_KEY").ok();
        if k.is_none() {
            eprintln!("SKIP: set LIGHTER_TEST_KEY to a throwaway Lighter API key");
        }
        k
    }
    const ACCOUNT: i64 = 281474976;

    fn signer_dir() -> Option<PathBuf> {
        let p = std::env::var_os("LIGHTER_SIGNER_DIR").map(PathBuf::from).unwrap_or_else(|| {
            PathBuf::from("signers")
        });
        if p.join(platform_lib_name()?).is_file() {
            Some(p)
        } else {
            eprintln!("SKIP: Go signer not found in {} (set LIGHTER_SIGNER_DIR)", p.display());
            None
        }
    }

    /// Compare a signed tx_info with the Python SDK output (Sig is randomised by the Schnorr signer and
    /// ExpiredAt is `now + 10 min` inside Go, so both are checked for shape only).
    fn assert_tx(got: &str, want: &str) {
        let mut g: Value = serde_json::from_str(got).expect("json");
        let mut w: Value = serde_json::from_str(want).expect("json");
        let sig = g["Sig"].as_str().expect("sig").to_string();
        assert_eq!(sig.len(), 108, "base64 of 80 bytes");
        let exp = g["ExpiredAt"].as_i64().expect("expired_at");
        let now_ms = (std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).expect("time").as_millis()) as i64;
        assert!((exp - now_ms - 599_000).abs() < 120_000, "ExpiredAt {exp} vs now {now_ms}");
        for v in [&mut g, &mut w] {
            let o = v.as_object_mut().expect("object");
            o.remove("Sig");
            o.remove("ExpiredAt");
        }
        assert_eq!(g, w);
        // key order of the Go JSON is part of what is sent
        let order = |t: &str| -> Vec<String> { serde_json::from_str::<serde_json::Map<String, Value>>(t).map(|m| m.keys().cloned().collect()).unwrap_or_default() };
        assert_eq!(order(got), order(want));
    }

    /// Run `f` on a thread that never exits. A C thread that called into the Go runtime gets an "extra M"
    /// bound to it, and Go tears that down in a pthread TSD destructor at thread exit; a signal arriving
    /// then makes Go's handler spin (observed: the test thread hung at 300 % CPU in
    /// `_pthread_tsd_cleanup -> _sigtramp`). Production calls the signer from the main (runtime) thread,
    /// which only goes away with the process, exactly like Python.
    fn on_go_thread(f: fn()) {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let r = std::panic::catch_unwind(f);
            let _ = tx.send(r.map_err(|e| e.downcast_ref::<String>().cloned().or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string())).unwrap_or_default()));
            loop {
                std::thread::park();
            }
        });
        match rx.recv() {
            Ok(Ok(())) => {}
            Ok(Err(msg)) => panic!("{msg}"),
            Err(_) => panic!("FFI thread died"),
        }
    }

    #[test]
    fn go_signer_matches_python_sdk_offline() {
        on_go_thread(go_signer_body);
    }

    #[test]
    fn signer_client_http_nonce_flow_against_a_local_server() {
        on_go_thread(signer_http_body);
    }

    /// Minimal HTTP/1.1 server: answers each request with the next scripted (status, body) for its path
    /// and records `METHOD path body`.
    async fn serve(listener: tokio::net::TcpListener, script: Rc<RefCell<Vec<(String, u16, String)>>>, log: Rc<RefCell<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        loop {
            let Ok((mut sock, _)) = listener.accept().await else { return };
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            let (head, body) = loop {
                let n = sock.read(&mut tmp).await.unwrap_or(0);
                if n == 0 {
                    break (String::new(), String::new());
                }
                buf.extend_from_slice(&tmp[..n]);
                if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&buf[..i]).to_string();
                    let len = head.lines().find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:").map(|v| v.trim().parse::<usize>().unwrap_or(0))).unwrap_or(0);
                    while buf.len() < i + 4 + len {
                        let n = sock.read(&mut tmp).await.unwrap_or(0);
                        if n == 0 {
                            break;
                        }
                        buf.extend_from_slice(&tmp[..n]);
                    }
                    break (head, String::from_utf8_lossy(&buf[i + 4..]).to_string());
                }
            };
            let first = head.lines().next().unwrap_or("").to_string();
            let mut parts = first.split(' ');
            let method = parts.next().unwrap_or("").to_string();
            let target = parts.next().unwrap_or("").to_string();
            let path = target.split('?').next().unwrap_or("").to_string();
            log.borrow_mut().push(format!("{method} {target} {body}"));
            let pos = script.borrow().iter().position(|(p, _, _)| *p == path);
            let (status, reply) = match pos {
                Some(i) => {
                    let (_, st, b) = script.borrow_mut().remove(i);
                    (st, b)
                }
                None => (404, "{}".to_string()),
            };
            let reason = if status == 200 { "OK" } else if status == 400 { "Bad Request" } else { "Not Found" };
            let resp = format!("HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}", reply.len());
            let _ = sock.write_all(resp.as_bytes()).await;
            let _ = sock.shutdown().await;
        }
    }

    fn pct_decode(s: &str) -> String {
        let b = s.as_bytes();
        let mut out = Vec::new();
        let mut i = 0;
        while i < b.len() {
            match b[i] {
                b'+' => out.push(b' '),
                b'%' if i + 2 < b.len() => {
                    out.push(u8::from_str_radix(&s[i + 1..i + 3], 16).unwrap_or(b'?'));
                    i += 2;
                }
                c => out.push(c),
            }
            i += 1;
        }
        String::from_utf8_lossy(&out).to_string()
    }

    fn signer_http_body() {
        let Some(dir) = signer_dir() else {
            return;
        };
        let Some(key) = key() else {
            return;
        };
        let lib = resolve_lib_path(&dir);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("rt");
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let url = format!("http://{}", listener.local_addr().expect("addr"));
            let ok = r#"{"code":200,"message":"{\"ratelimit\": \"didn't use volume quota\"}","tx_hash":"0x1","predicted_execution_time_ms":1762300000123,"volume_quota_remaining":-1}"#;
            let script = Rc::new(RefCell::new(vec![
                ("/api/v1/nextNonce".to_string(), 200, r#"{"code":200,"nonce":500}"#.to_string()),
                ("/api/v1/sendTx".to_string(), 200, ok.to_string()),
                ("/api/v1/sendTx".to_string(), 400, r#"{"code":21104,"message":"invalid nonce"}"#.to_string()),
                ("/api/v1/nextNonce".to_string(), 200, r#"{"code":200,"nonce":502}"#.to_string()),
                ("/".to_string(), 200, r#"{"contract_address":"0x"}"#.to_string()),
            ]));
            let log = Rc::new(RefCell::new(Vec::new()));
            tokio::task::spawn_local(serve(listener, Rc::clone(&script), Rc::clone(&log)));
            let sc = SignerClient::new(&url, ACCOUNT, 4, &key, 304, &lib).expect("client");
            let args = CreateOrderArgs {
                market_index: 4097,
                client_order_index: 1762300000001,
                base_amount: 500,
                price: 16001,
                is_ask: false,
                order_type: 1,
                time_in_force: 0,
                reduce_only: false,
                trigger_price: 0,
                order_expiry: 0,
                nonce: -1,
                api_key_index: 255,
                account_index: 0,
            };
            let (tx, resp, err) = sc.create_order(args.clone()).await.expect("sent");
            assert!(err.is_none());
            let resp = resp.expect("resp");
            assert!(!resp.sdk_code_failed() && !resp.venue_code_failed());
            let tx = tx.expect("tx");
            let sent: Value = serde_json::from_str(&tx.tx_info).expect("json");
            assert_eq!((sent["Nonce"].as_i64(), sent["ApiKeyIndex"].as_i64(), sent["AccountIndex"].as_i64()), (Some(500), Some(4), Some(ACCOUNT)));
            assert_eq!(sc.nonce_manager.get(4), Some(500));
            // the form body is tx_type=14&tx_info=<urlencoded json>
            let l = log.borrow().clone();
            assert_eq!(l[0], "GET /api/v1/nextNonce?account_index=281474976&api_key_index=4 ");
            let form = l[1].strip_prefix("POST /api/v1/sendTx ").expect("post");
            let (t, i) = form.split_once('&').expect("two fields");
            assert_eq!(t, "tx_type=14");
            assert_eq!(pct_decode(i.strip_prefix("tx_info=").expect("tx_info")), tx.tx_info);
            // 400 invalid nonce: hard refresh inside the SDK (server 502 -> 501), returned as an error string
            let (tx2, resp2, err2) = sc.create_order(args.clone()).await.expect("handled");
            assert!(tx2.is_none() && resp2.is_none());
            assert_eq!(err2.as_deref(), Some("HTTP response body: code=21104 message='invalid nonce' additional_properties={}"));
            assert_eq!(sc.nonce_manager.get(4), Some(501));
            sc.root_status().await.expect("keep-warm");
            assert_eq!(log.borrow().len(), 5);
            assert!(script.borrow().is_empty());
            // a closed session fails like aiohttp's
            sc.close().await;
            let e = sc.root_status().await.expect_err("closed");
            assert_eq!(e.type_and_msg(), "RuntimeError: Session is closed");
        });
    }

    fn go_signer_body() {
        let Some(dir) = signer_dir() else {
            return;
        };
        let Some(key) = key() else {
            return;
        };
        let lib = resolve_lib_path(&dir);
        assert!(lib.ends_with("lighter-signer-darwin-arm64.dylib"));
        let go = GoSigner::load(&lib).expect("dlopen");
        // python: SignerClient(..., {4: "abcd"}) -> Exception(err)
        assert_eq!(go.create_client("http://127.0.0.1:9", "abcd", 304, 4, 1).expect_err("bad key"), "error occurred when creating TxClient. err: invalid private key length. expected: 40 got: 2");
        go.create_client("http://127.0.0.1:9", key.trim_start_matches("0x"), 304, 4, ACCOUNT).expect("CreateClient is offline");

        let args = CreateOrderArgs {
            market_index: 4097,
            client_order_index: 1762300000001,
            base_amount: 1234,
            price: 15432,
            is_ask: true,
            order_type: 1,
            time_in_force: 0,
            reduce_only: false,
            trigger_price: 0,
            order_expiry: 0,
            nonce: 77,
            api_key_index: 4,
            account_index: ACCOUNT,
        };
        let tx = go.sign_create_order(&args).expect("sign");
        assert_eq!(tx.tx_type, 14);
        assert_eq!(tx.tx_hash.len(), 80);
        assert_tx(
            &tx.tx_info,
            r#"{"AccountIndex":281474976,"ApiKeyIndex":4,"MarketIndex":4097,"ClientOrderIndex":1762300000001,"BaseAmount":1234,"Price":15432,"IsAsk":1,"Type":1,"TimeInForce":0,"ReduceOnly":0,"TriggerPrice":0,"OrderExpiry":0,"ExpiredAt":1793826965045,"Nonce":77,"Sig":"cLEWbVGEg2P2H4FmfxIuqZ7/LcNHtsueP9GGHDd1ssdLWpHqcsWSOVPrl75wWFZps8KuyGVrnOqSBtI/j74G0Ai8ovRhaJ9VN7jI9x25gEs=","L2TxAttributes":null}"#,
        );
        let args2 = CreateOrderArgs { client_order_index: 1762300000002, base_amount: 500, price: 16001, is_ask: false, reduce_only: true, nonce: 78, ..args.clone() };
        let tx = go.sign_create_order(&args2).expect("sign");
        assert_tx(
            &tx.tx_info,
            r#"{"AccountIndex":281474976,"ApiKeyIndex":4,"MarketIndex":4097,"ClientOrderIndex":1762300000002,"BaseAmount":500,"Price":16001,"IsAsk":0,"Type":1,"TimeInForce":0,"ReduceOnly":1,"TriggerPrice":0,"OrderExpiry":0,"ExpiredAt":1793826965046,"Nonce":78,"Sig":"x","L2TxAttributes":null}"#,
        );
        let tx = go.sign_update_leverage(4097, (10_000.0f64 / 3.0) as i32, 1, 79, 4, ACCOUNT).expect("lev");
        assert_eq!(tx.tx_type, 20);
        assert_tx(&tx.tx_info, r#"{"AccountIndex":281474976,"ApiKeyIndex":4,"MarketIndex":4097,"InitialMarginFraction":3333,"MarginMode":1,"ExpiredAt":0,"Nonce":79,"Sig":"x","L2TxAttributes":null}"#);
        let tx = go.sign_update_margin(4097, usdc_amount_units(12.34), 1, 80, 4, ACCOUNT).expect("margin");
        assert_eq!(tx.tx_type, 29);
        assert_tx(&tx.tx_info, r#"{"AccountIndex":281474976,"ApiKeyIndex":4,"MarketIndex":4097,"USDCAmount":12340000,"Direction":1,"ExpiredAt":0,"Nonce":80,"Sig":"x","L2TxAttributes":null}"#);
        // auth token: "<deadline>:<account>:<key>:<sig>" (sig randomised)
        let tok = go.create_auth_token(1762300600, 4, ACCOUNT).expect("token");
        assert!(tok.starts_with("1762300600:281474976:4:"), "{tok}");
        assert_eq!(tok.len(), "1762300600:281474976:4:".len() + 160);
        // a sign error (unknown client) comes back as Err, freed, no panic
        let e = go.sign_create_order(&CreateOrderArgs { api_key_index: 9, ..args.clone() }).expect_err("no client for key 9");
        assert!(!e.is_empty());

        // the SDK wrapper: strips 0x, CreateClient offline, token for our key
        let sc = SignerClient::new("http://127.0.0.1:9", ACCOUNT, 4, &key, 304, &lib).expect("signer client");
        let tok = sc.create_auth_token_with_expiry().expect("token");
        let deadline: i64 = tok.split(':').next().and_then(|s| s.parse().ok()).expect("deadline");
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).expect("time").as_secs() as i64;
        assert!((deadline - now - 600).abs() <= 2);
        match SignerClient::new("http://127.0.0.1:9", ACCOUNT, 4, "0xabcd", 304, &lib) {
            Err(e) => assert_eq!((e.class.as_str(), e.msg.as_str()), ("Exception", "error occurred when creating TxClient. err: invalid private key length. expected: 40 got: 2")),
            Ok(_) => panic!("bad key accepted"),
        }
    }
}

// TKN and DEF on ONE Lighter key -> the two processes take turns through a file
#[test]
fn shared_nonce_two_processes_take_turns_without_reusing_a_nonce() {
    use entropy_arb_rs::venue::lighter::SharedNonce;
    run_paused(async {
        let dir = std::env::temp_dir().join(format!("nonce-share-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let base = dir.join("lighter-nonce").display().to_string();
        let _ = std::fs::remove_file(format!("{base}.1.4"));
        let a = NonceManager::with_shared(1, 4, Some(SharedNonce::at(&base, 1, 4)));
        let b = NonceManager::with_shared(1, 4, Some(SharedNonce::at(&base, 1, 4)));
        let fetches = Cell::new(0);
        let fetch = || {
            fetches.set(fetches.get() + 1);
            async { Ok::<i64, SdkError>(100) }
        };
        let used = RefCell::new(Vec::new());
        for nm in [&a, &b, &b, &a, &b] {
            with_managed_nonce(nm, fetch, |n, _| {
                used.borrow_mut().push(n);
                async { Ok((None, ok200(), None)) }
            })
            .await
            .expect("ok");
        }
        // one server fetch only (the file carries the rest), strictly consecutive across both processes
        assert_eq!(*used.borrow(), vec![100, 101, 102, 103, 104]);
        assert_eq!(fetches.get(), 1);
        // a rejected send gives the nonce back for the OTHER process too
        with_managed_nonce(&a, fetch, |_, _| async { Ok((None, Some(RespSendTx::with_code(21000, None)), None)) }).await.expect("ok");
        with_managed_nonce(&b, fetch, |n, _| {
            used.borrow_mut().push(n);
            async { Ok((None, ok200(), None)) }
        })
        .await
        .expect("ok");
        assert_eq!(used.borrow().last(), Some(&105));
        assert_eq!(std::fs::read_to_string(format!("{base}.1.4")).unwrap().trim(), "105");
        // an unknown outcome (transport error): the file is left empty and the NEXT process asks the server
        // instead of trusting a nonce that may or may not have been used
        let r = with_managed_nonce(&a, fetch, |_, _| async { Err::<TxTriple, SdkError>(SdkError::Timeout) }).await;
        assert!(r.is_err());
        assert_eq!(std::fs::read_to_string(format!("{base}.1.4")).unwrap().trim(), "");
        let before = fetches.get();
        with_managed_nonce(&b, fetch, |n, _| {
            used.borrow_mut().push(n);
            async { Ok((None, ok200(), None)) }
        })
        .await
        .expect("ok");
        assert_eq!(fetches.get(), before + 1);
        assert_eq!(used.borrow().last(), Some(&100)); // the test server always answers 100
        assert_eq!(std::fs::read_to_string(format!("{base}.1.4")).unwrap().trim(), "100");
        with_managed_nonce(&a, fetch, |_, _| async { Ok((None, ok200(), None)) }).await.expect("ok");
        // the other process mid-send (lock held): give up after the wait, nothing signed, nonce untouched
        let held = SharedNonce::at(&base, 1, 4).lock(1.0).await.expect("lock");
        let called = Cell::new(false);
        let r = with_managed_nonce(&a, fetch, |_, _| {
            called.set(true);
            async { Ok((None, ok200(), None)) }
        })
        .await
        .expect("definite failure, not an error");
        assert!(!called.get());
        assert!(r.0.is_none() && r.1.is_none() && r.2.as_deref().is_some_and(|e| e.contains("busy")));
        assert_eq!(a.get(4), Some(101)); // its own cache, untouched by the failed turn
        drop(held);
        // without the env var nothing is shared
        assert!(NonceManager::new(1, 4).shared.is_none());
        let _ = std::fs::remove_dir_all(&dir);
    });
}
