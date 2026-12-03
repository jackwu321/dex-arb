//! Unit & in-process loopback tests for the local HL WebSocket feed hub (`src/feeds/hl_hub.rs`).
//! Zero external network access.

use async_trait::async_trait;
use entropy_arb_rs::feeds::hl::{subscribe_bbo, subscribe_l2book};
use entropy_arb_rs::feeds::hl_hub::{
    classify_upstream_frame, parse_client_frame, shard_for_coin, BoundHub, ClientMsg, HubConfig, HubRouter, SubKey, SubKind, APP_PONG,
};
use entropy_arb_rs::feeds::{FeedError, WsConnector, WsRecv, WsTransport};
use entropy_arb_rs::sync::Event;
use futures_util::{SinkExt, StreamExt};
use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

#[test]
fn parse_and_classify_frames() {
    let l2_sub = subscribe_l2book("xyz:NVDA");
    match parse_client_frame(&l2_sub) {
        ClientMsg::Subscribe { key, .. } => assert_eq!(key, SubKey::new(SubKind::L2Book, "xyz:NVDA")),
        other => panic!("expected Subscribe, got {other:?}"),
    }
    let bbo_sub = subscribe_bbo("xyz:SOXL");
    match parse_client_frame(&bbo_sub) {
        ClientMsg::Subscribe { key, .. } => assert_eq!(key, SubKey::new(SubKind::Bbo, "xyz:SOXL")),
        other => panic!("expected Subscribe, got {other:?}"),
    }
    assert_eq!(parse_client_frame(r#"{"method": "ping"}"#), ClientMsg::Ping);
    assert!(matches!(parse_client_frame("not-json"), ClientMsg::Unsupported(_)));
    assert!(matches!(
        parse_client_frame(r#"{"method":"subscribe","subscription":{"type":"trades","coin":"xyz:NVDA"}}"#),
        ClientMsg::Unsupported(_)
    ));

    let l2_frame = r#"{"channel":"l2Book","data":{"coin":"xyz:NVDA","time":1700000000000,"levels":[[],[]]}}"#;
    assert_eq!(classify_upstream_frame(l2_frame), Some(SubKey::new(SubKind::L2Book, "xyz:NVDA")));
    let bbo_frame = r#"{"channel":"bbo","data":{"coin":"xyz:NVDA","time":1700000000001,"bbo":[null,null]}}"#;
    assert_eq!(classify_upstream_frame(bbo_frame), Some(SubKey::new(SubKind::Bbo, "xyz:NVDA")));
    assert_eq!(classify_upstream_frame(r#"{"channel":"pong"}"#), None);
}

#[test]
fn router_deduplicates_fans_out_caches_and_cleans_up() {
    let mut r = HubRouter::new(2);
    let nvda_l2 = SubKey::new(SubKind::L2Book, "xyz:NVDA");
    let nvda_bbo = SubKey::new(SubKind::Bbo, "xyz:NVDA");
    let soxl_l2 = SubKey::new(SubKind::L2Book, "xyz:SOXL");

    // Same coin (l2Book + bbo) must map to the exact same shard.
    assert_eq!(shard_for_coin("xyz:NVDA", 2), r.shard_for(&nvda_l2));
    assert_eq!(r.shard_for(&nvda_l2), r.shard_for(&nvda_bbo));

    // Client 1 subscribes to NVDA l2Book -> triggers upstream subscribe, no cached frame yet.
    let o1 = r.subscribe(1, nvda_l2.clone());
    assert_eq!(o1.upstream_subscribe, Some((r.shard_for(&nvda_l2), nvda_l2.clone())));
    assert_eq!(o1.cached_frame, None);

    // Client 2 subscribes to NVDA l2Book -> deduplicated (no second upstream subscribe).
    let o2 = r.subscribe(2, nvda_l2.clone());
    assert_eq!(o2.upstream_subscribe, None);
    assert_eq!(o2.cached_frame, None);

    // Client 2 also subscribes to SOXL l2Book.
    let o3 = r.subscribe(2, soxl_l2.clone());
    assert!(o3.upstream_subscribe.is_some());

    // Upstream sends NVDA l2Book frame -> fans out to BOTH client 1 and client 2, and caches it.
    let frame = r#"{"channel":"l2Book","data":{"coin":"xyz:NVDA","time":123,"levels":[[{"px":"100","sz":"5","n":1}],[{"px":"101","sz":"5","n":1}]]}}"#;
    let (k, recips) = r.on_upstream_frame(frame).expect("routed");
    assert_eq!(k, nvda_l2);
    assert_eq!(recips, vec![1, 2]);

    // Client 3 joins later -> gets immediate cached snapshot, no upstream subscribe.
    let o4 = r.subscribe(3, nvda_l2.clone());
    assert_eq!(o4.upstream_subscribe, None);
    assert_eq!(o4.cached_frame.as_deref(), Some(frame));

    // Upstream shard disconnect clears cached frames for that shard so new clients don't get stale snapshots.
    let nvda_shard = r.shard_for(&nvda_l2);
    r.on_upstream_disconnect(nvda_shard);
    let o5 = r.subscribe(4, nvda_l2.clone());
    assert_eq!(o5.cached_frame, None);

    // Removing clients only unsubscribes upstream when the last subscriber leaves.
    assert!(r.remove_client(1).is_empty());
    assert!(r.remove_client(3).is_empty());
    assert!(r.remove_client(4).is_empty());
    let removed = r.remove_client(2);
    assert_eq!(removed.len(), 2);
    assert!(removed.iter().any(|(_, k)| *k == nvda_l2));
    assert!(removed.iter().any(|(_, k)| *k == soxl_l2));
    assert_eq!(r.subscription_count(), 0);
}

#[test]
fn router_sharding_caps_upstream_sockets_for_25_coins() {
    let mut r = HubRouter::new(2);
    let coins = [
        "xyz:AAPL", "xyz:AMD", "xyz:AMZN", "xyz:ANT", "xyz:BE", "xyz:BRENTOIL", "xyz:CBRS",
        "xyz:CRCL", "xyz:CRWV", "xyz:DRAM", "xyz:GOOGL", "xyz:INTC", "xyz:META", "xyz:MRVL",
        "xyz:MSFT", "xyz:MSTR", "xyz:MU", "xyz:NBIS", "xyz:NVDA", "xyz:ORCL", "xyz:SKHY",
        "xyz:SNDK", "xyz:SOXL", "xyz:SPCX", "xyz:TSLA",
    ];
    for (idx, coin) in coins.iter().enumerate() {
        let cid = (idx + 1) as u64;
        r.subscribe(cid, SubKey::new(SubKind::L2Book, *coin));
        r.subscribe(cid, SubKey::new(SubKind::Bbo, *coin));
    }
    let s0 = r.shard_subscriptions(0);
    let s1 = r.shard_subscriptions(1);
    assert_eq!(s0.len() + s1.len(), coins.len() * 2);
    assert!(!s0.is_empty() && !s1.is_empty(), "both shards should carry load");
}

// -------------------------------------------------------------------------------------------------
// In-process loopback WS end-to-end test (fake upstream connector + real local TCP WS clients)
// -------------------------------------------------------------------------------------------------

struct FakeUpstreamTransport {
    sent: Rc<RefCell<Vec<String>>>,
    rx: mpsc::UnboundedReceiver<Result<WsRecv, FeedError>>,
}

#[async_trait(?Send)]
impl WsTransport for FakeUpstreamTransport {
    async fn send(&mut self, text: String) -> Result<(), FeedError> {
        self.sent.borrow_mut().push(text);
        Ok(())
    }

    async fn recv(&mut self) -> Result<WsRecv, FeedError> {
        match self.rx.recv().await {
            Some(item) => item,
            None => Ok(WsRecv::ClosedOk),
        }
    }

    async fn close(&mut self) {}
}

struct FakeUpstreamConnector {
    connects: Rc<RefCell<usize>>,
    sent: Rc<RefCell<Vec<String>>>,
    rxs: RefCell<Vec<mpsc::UnboundedReceiver<Result<WsRecv, FeedError>>>>,
}

#[async_trait(?Send)]
impl WsConnector for FakeUpstreamConnector {
    async fn connect(&self, _url: &str) -> Result<Box<dyn WsTransport>, FeedError> {
        *self.connects.borrow_mut() += 1;
        let rx = self.rxs.borrow_mut().remove(0);
        Ok(Box::new(FakeUpstreamTransport {
            sent: Rc::clone(&self.sent),
            rx,
        }))
    }
}

#[test]
fn loopback_hub_multiplexes_two_clients_over_one_upstream_and_replays_cached_frame() {
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let local = tokio::task::LocalSet::new();
    local.block_on(&rt, async {
        let (up_tx, up_rx) = mpsc::unbounded_channel();
        let connects = Rc::new(RefCell::new(0usize));
        let sent = Rc::new(RefCell::new(Vec::<String>::new()));
        let conn: Rc<dyn WsConnector> = Rc::new(FakeUpstreamConnector {
            connects: Rc::clone(&connects),
            sent: Rc::clone(&sent),
            rxs: RefCell::new(vec![up_rx]),
        });

        let cfg = HubConfig {
            upstream_url: "wss://fake.local/ws".to_string(),
            upstream_sockets: 1,
            ping_sec: 30.0,
            data_timeout_sec: 0.0,
            status_interval_sec: 0.0,
            close_clients_on_upstream_disconnect: false,
        };
        let hub = BoundHub::bind("127.0.0.1:0", cfg, conn).await.unwrap();
        let url = format!("ws://{}", hub.local_addr);
        let stop = Event::new();
        let hub_task = tokio::task::spawn_local(hub.run(Rc::clone(&stop)));

        // Connect Client 1 and subscribe to xyz:NVDA l2Book + send ping.
        let (mut c1, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
        c1.send(Message::text(r#"{"method": "ping"}"#)).await.unwrap();
        let pong = tokio::time::timeout(Duration::from_secs(2), c1.next()).await.unwrap().unwrap().unwrap();
        assert_eq!(pong.into_text().unwrap().as_str(), APP_PONG);

        c1.send(Message::text(subscribe_l2book("xyz:NVDA"))).await.unwrap();
        let ack1 = tokio::time::timeout(Duration::from_secs(2), c1.next()).await.unwrap().unwrap().unwrap();
        assert!(ack1.into_text().unwrap().contains("subscriptionResponse"));

        // Wait briefly for upstream subscribe to be sent on the single upstream connection.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(*connects.borrow(), 1);
        assert!(sent.borrow().iter().any(|s| s == &subscribe_l2book("xyz:NVDA")));

        // Push one upstream l2Book frame; Client 1 must receive the identical JSON string verbatim.
        let raw_l2 = r#"{"channel":"l2Book","data":{"coin":"xyz:NVDA","time":1700000000123,"levels":[[{"px":"150.0","sz":"10","n":1}],[{"px":"150.1","sz":"10","n":1}]]}}"#;
        up_tx.send(Ok(WsRecv::Text(raw_l2.to_string()))).unwrap();
        let f1 = tokio::time::timeout(Duration::from_secs(2), c1.next()).await.unwrap().unwrap().unwrap();
        assert_eq!(f1.into_text().unwrap().as_str(), raw_l2);

        // Connect Client 2 and subscribe to the SAME coin -> must get ack + cached snapshot immediately,
        // with NO second upstream connection and NO duplicate upstream subscribe.
        let (mut c2, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
        c2.send(Message::text(subscribe_l2book("xyz:NVDA"))).await.unwrap();
        let ack2 = tokio::time::timeout(Duration::from_secs(2), c2.next()).await.unwrap().unwrap().unwrap();
        assert!(ack2.into_text().unwrap().contains("subscriptionResponse"));
        let cached = tokio::time::timeout(Duration::from_secs(2), c2.next()).await.unwrap().unwrap().unwrap();
        assert_eq!(cached.into_text().unwrap().as_str(), raw_l2);
        assert_eq!(*connects.borrow(), 1);
        let sub_count = sent.borrow().iter().filter(|s| *s == &subscribe_l2book("xyz:NVDA")).count();
        assert_eq!(sub_count, 1);

        // Push a second live frame -> BOTH clients receive it verbatim.
        let raw_l2_2 = r#"{"channel":"l2Book","data":{"coin":"xyz:NVDA","time":1700000000456,"levels":[[{"px":"150.2","sz":"8","n":1}],[{"px":"150.3","sz":"8","n":1}]]}}"#;
        up_tx.send(Ok(WsRecv::Text(raw_l2_2.to_string()))).unwrap();
        let f1b = tokio::time::timeout(Duration::from_secs(2), c1.next()).await.unwrap().unwrap().unwrap();
        let f2b = tokio::time::timeout(Duration::from_secs(2), c2.next()).await.unwrap().unwrap().unwrap();
        assert_eq!(f1b.into_text().unwrap().as_str(), raw_l2_2);
        assert_eq!(f2b.into_text().unwrap().as_str(), raw_l2_2);

        stop.set();
        let _ = tokio::time::timeout(Duration::from_secs(2), hub_task).await;
    });
}

#[test]
fn loopback_hub_closes_affected_clients_on_upstream_disconnect_when_enabled() {
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let local = tokio::task::LocalSet::new();
    local.block_on(&rt, async {
        let (up_tx, up_rx) = mpsc::unbounded_channel();
        let connects = Rc::new(RefCell::new(0usize));
        let sent = Rc::new(RefCell::new(Vec::<String>::new()));
        let conn: Rc<dyn WsConnector> = Rc::new(FakeUpstreamConnector {
            connects: Rc::clone(&connects),
            sent: Rc::clone(&sent),
            rxs: RefCell::new(vec![up_rx]),
        });

        let cfg = HubConfig {
            upstream_url: "wss://fake.local/ws".to_string(),
            upstream_sockets: 1,
            ping_sec: 30.0,
            data_timeout_sec: 0.0,
            status_interval_sec: 0.0,
            close_clients_on_upstream_disconnect: true,
        };
        let hub = BoundHub::bind("127.0.0.1:0", cfg, conn).await.unwrap();
        let url = format!("ws://{}", hub.local_addr);
        let stop = Event::new();
        let hub_task = tokio::task::spawn_local(hub.run(Rc::clone(&stop)));

        let (mut c1, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
        c1.send(Message::text(subscribe_l2book("xyz:NVDA"))).await.unwrap();
        let ack = tokio::time::timeout(Duration::from_secs(2), c1.next()).await.unwrap().unwrap().unwrap();
        assert!(ack.into_text().unwrap().contains("subscriptionResponse"));
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Simulate upstream error -> hub must close affected client so engine reconnects explicitly.
        up_tx.send(Err(FeedError("upstream reset".to_string()))).unwrap();
        let closed = tokio::time::timeout(Duration::from_secs(2), c1.next()).await.unwrap();
        assert!(
            matches!(closed, None | Some(Ok(Message::Close(_))) | Some(Err(_))),
            "expected downstream close after upstream disconnect, got {closed:?}"
        );

        stop.set();
        let _ = tokio::time::timeout(Duration::from_secs(2), hub_task).await;
    });
}
