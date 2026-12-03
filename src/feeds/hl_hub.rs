//! Local Hyperliquid public market-data WebSocket multiplexing hub.
//!
//! Hyperliquid enforces a strict 15-connection-per-IP limit (`1008 Cannot open more than 15
//! connections`). Running 20+ engine processes on one host therefore exceeds the cap if every
//! engine connects directly to `wss://api.hyperliquid.xyz/ws`.
//!
//! This module implements a single-threaded (`LocalSet`) local WS hub that:
//! - multiplexes `l2Book` and `bbo` subscriptions from any number of local engine clients over
//!   at most `upstream_sockets` (default 2) upstream HL WebSocket connections,
//! - deterministically pins each coin (`l2Book` + `bbo`) to the same upstream shard so per-coin
//!   updates preserve ordering,
//! - forwards upstream JSON frames verbatim to subscribed clients,
//! - caches the latest live frame per subscription (cleared on upstream disconnect) so newly
//!   connected or reconnecting engines receive an immediate snapshot, and
//! - isolates slow clients with bounded per-client outbound queues.

use crate::feeds::hl::{subscribe_bbo, subscribe_l2book, APP_PING};
use crate::feeds::{Backoff, SharedConnector, WsRecv};
use crate::logfmt::names::FEEDS;
use crate::sync::{self, Event};
use crate::{log_info, log_warning};
use futures_util::{SinkExt, StreamExt};
use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::Message;

/// Maximum queued outbound frames per local client before disconnecting a stalled client.
pub const CLIENT_QUEUE_CAP: usize = 256;

/// HL application-level pong reply (`{"channel":"pong"}`).
pub const APP_PONG: &str = r#"{"channel":"pong"}"#;

/// Unique client connection identifier inside the hub.
pub type ClientId = u64;

/// Supported HL public book subscription channels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum SubKind {
    L2Book,
    Bbo,
}

impl SubKind {
    pub fn as_str(self) -> &'static str {
        match self {
            SubKind::L2Book => "l2Book",
            SubKind::Bbo => "bbo",
        }
    }
}

/// Subscription key for routing and deduplication (`(channel, coin)`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SubKey {
    pub kind: SubKind,
    pub coin: String,
}

impl SubKey {
    pub fn new(kind: SubKind, coin: impl Into<String>) -> Self {
        Self { kind, coin: coin.into() }
    }

    /// Upstream HL subscribe JSON frame (exact format expected by HL WS).
    pub fn subscribe_frame(&self) -> String {
        match self.kind {
            SubKind::L2Book => subscribe_l2book(&self.coin),
            SubKind::Bbo => subscribe_bbo(&self.coin),
        }
    }

    /// Upstream HL unsubscribe JSON frame.
    pub fn unsubscribe_frame(&self) -> String {
        let sub = match self.kind {
            SubKind::L2Book => serde_json::json!({
                "type": "l2Book",
                "coin": self.coin,
                "fast": true,
            }),
            SubKind::Bbo => serde_json::json!({
                "type": "bbo",
                "coin": self.coin,
            }),
        };
        serde_json::json!({
            "method": "unsubscribe",
            "subscription": sub,
        })
        .to_string()
    }
}

/// Parsed client-to-hub JSON message.
#[derive(Debug, Clone, PartialEq)]
pub enum ClientMsg {
    Subscribe {
        key: SubKey,
        raw_subscription: serde_json::Value,
    },
    Unsubscribe {
        key: SubKey,
    },
    Ping,
    Unsupported(String),
}

/// Deterministic FNV-1a coin -> upstream shard mapping. Both `l2Book` and `bbo` for the same coin
/// land on the same shard.
pub fn shard_for_coin(coin: &str, num_shards: usize) -> usize {
    let n = num_shards.max(1);
    let mut hash: u64 = 0xcbf29ce484222325;
    for &b in coin.as_bytes() {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    (hash as usize) % n
}

/// Parse an incoming JSON text frame sent by a local engine client.
pub fn parse_client_frame(raw: &str) -> ClientMsg {
    let val: serde_json::Value = match serde_json::from_str(raw) {
        Ok(v) => v,
        Err(e) => return ClientMsg::Unsupported(format!("invalid json: {e}")),
    };
    let method = val.get("method").and_then(|v| v.as_str()).unwrap_or("");
    match method {
        "ping" => ClientMsg::Ping,
        "subscribe" | "unsubscribe" => {
            let Some(sub) = val.get("subscription") else {
                return ClientMsg::Unsupported("missing subscription object".to_string());
            };
            let kind = match sub.get("type").and_then(|v| v.as_str()) {
                Some("l2Book") => SubKind::L2Book,
                Some("bbo") => SubKind::Bbo,
                other => {
                    return ClientMsg::Unsupported(format!(
                        "unsupported subscription type: {}",
                        other.unwrap_or("<missing>")
                    ));
                }
            };
            let Some(coin) = sub.get("coin").and_then(|v| v.as_str()).filter(|c| !c.is_empty()) else {
                return ClientMsg::Unsupported("missing subscription coin".to_string());
            };
            let key = SubKey::new(kind, coin.to_string());
            if method == "subscribe" {
                ClientMsg::Subscribe { key, raw_subscription: sub.clone() }
            } else {
                ClientMsg::Unsubscribe { key }
            }
        }
        other => ClientMsg::Unsupported(format!("unsupported method: {other}")),
    }
}

/// Synthesize HL's `subscriptionResponse` ack for a client subscribe/unsubscribe frame.
pub fn subscription_response_frame(method: &str, raw_subscription: &serde_json::Value) -> String {
    serde_json::json!({
        "channel": "subscriptionResponse",
        "data": {
            "method": method,
            "subscription": raw_subscription,
        }
    })
    .to_string()
}

/// Classify an upstream HL market-data frame (`l2Book` or `bbo`) into its routing [`SubKey`].
/// Returns `None` for non-market-data frames (`pong`, `subscriptionResponse`, `error`, etc.).
pub fn classify_upstream_frame(raw: &str) -> Option<SubKey> {
    let val: serde_json::Value = serde_json::from_str(raw).ok()?;
    let kind = match val.get("channel")?.as_str()? {
        "l2Book" => SubKind::L2Book,
        "bbo" => SubKind::Bbo,
        _ => return None,
    };
    let coin = val.get("data")?.get("coin")?.as_str()?;
    if coin.is_empty() {
        return None;
    }
    Some(SubKey::new(kind, coin.to_string()))
}

/// Result of registering a client's subscription in [`HubRouter`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscribeOutcome {
    /// `Some((shard, key))` when this is the first subscriber for `key` and upstream must subscribe.
    pub upstream_subscribe: Option<(usize, SubKey)>,
    /// Cached latest live frame for `key`, to be replayed immediately to the subscribing client.
    pub cached_frame: Option<String>,
}

/// Pure, network-free subscription & fan-out router.
#[derive(Debug)]
pub struct HubRouter {
    num_shards: usize,
    clients: HashMap<ClientId, HashSet<SubKey>>,
    subs: HashMap<SubKey, BTreeSet<ClientId>>,
    latest: HashMap<SubKey, String>,
}

impl HubRouter {
    pub fn new(num_shards: usize) -> Self {
        Self {
            num_shards: num_shards.max(1),
            clients: HashMap::new(),
            subs: HashMap::new(),
            latest: HashMap::new(),
        }
    }

    pub fn num_shards(&self) -> usize {
        self.num_shards
    }

    pub fn client_count(&self) -> usize {
        self.clients.len()
    }

    pub fn subscription_count(&self) -> usize {
        self.subs.len()
    }

    pub fn shard_for(&self, key: &SubKey) -> usize {
        shard_for_coin(&key.coin, self.num_shards)
    }

    pub fn add_client(&mut self, id: ClientId) {
        self.clients.entry(id).or_default();
    }

    /// Subscribe `id` to `key`. Deduplicates upstream subscriptions and returns any live cached frame.
    pub fn subscribe(&mut self, id: ClientId, key: SubKey) -> SubscribeOutcome {
        self.clients.entry(id).or_default().insert(key.clone());
        let entry = self.subs.entry(key.clone()).or_default();
        let first = entry.is_empty();
        entry.insert(id);
        let upstream_subscribe = if first { Some((self.shard_for(&key), key.clone())) } else { None };
        let cached_frame = self.latest.get(&key).cloned();
        SubscribeOutcome { upstream_subscribe, cached_frame }
    }

    /// Unsubscribe `id` from `key`. Returns `Some((shard, key))` if no subscribers remain.
    pub fn unsubscribe(&mut self, id: ClientId, key: &SubKey) -> Option<(usize, SubKey)> {
        if let Some(csubs) = self.clients.get_mut(&id) {
            csubs.remove(key);
        }
        let remove_key = match self.subs.get_mut(key) {
            Some(set) => {
                set.remove(&id);
                set.is_empty()
            }
            None => false,
        };
        if remove_key {
            self.subs.remove(key);
            self.latest.remove(key);
            Some((self.shard_for(key), key.clone()))
        } else {
            None
        }
    }

    /// Remove client `id` and return every `(shard, key)` whose subscriber count dropped to 0.
    pub fn remove_client(&mut self, id: ClientId) -> Vec<(usize, SubKey)> {
        let Some(csubs) = self.clients.remove(&id) else {
            return Vec::new();
        };
        let mut removed = Vec::new();
        for key in csubs {
            let empty = match self.subs.get_mut(&key) {
                Some(set) => {
                    set.remove(&id);
                    set.is_empty()
                }
                None => false,
            };
            if empty {
                self.subs.remove(&key);
                self.latest.remove(&key);
                removed.push((self.shard_for(&key), key));
            }
        }
        removed.sort();
        removed
    }

    /// Process a raw JSON frame from upstream: updates the live cache (if subscribed) and returns
    /// `(key, subscriber_client_ids)` in deterministic order.
    pub fn on_upstream_frame(&mut self, raw: &str) -> Option<(SubKey, Vec<ClientId>)> {
        let key = classify_upstream_frame(raw)?;
        let subs = self.subs.get(&key)?;
        self.latest.insert(key.clone(), raw.to_string());
        Some((key, subs.iter().copied().collect()))
    }

    /// Clear cached frames for `shard` when its upstream connection drops so new/reconnecting
    /// clients never receive stale pre-disconnect data.
    pub fn on_upstream_disconnect(&mut self, shard: usize) {
        let n = self.num_shards;
        self.latest.retain(|k, _| shard_for_coin(&k.coin, n) != shard);
    }

    /// All currently active subscriptions belonging to `shard`, sorted deterministically.
    pub fn shard_subscriptions(&self, shard: usize) -> Vec<SubKey> {
        let mut out: Vec<SubKey> = self
            .subs
            .keys()
            .filter(|k| self.shard_for(k) == shard)
            .cloned()
            .collect();
        out.sort();
        out
    }

    /// All clients currently subscribed to at least one key assigned to `shard`.
    pub fn shard_clients(&self, shard: usize) -> Vec<ClientId> {
        let mut out = BTreeSet::new();
        for (k, cids) in &self.subs {
            if self.shard_for(k) == shard {
                out.extend(cids.iter().copied());
            }
        }
        out.into_iter().collect()
    }
}

/// Configuration for running the local HL feed hub server.
#[derive(Debug, Clone)]
pub struct HubConfig {
    pub upstream_url: String,
    pub upstream_sockets: usize,
    pub ping_sec: f64,
    pub data_timeout_sec: f64,
    pub status_interval_sec: f64,
    /// When true, close downstream clients subscribed to a shard when that shard's upstream
    /// connection drops, forcing engines to mark `book.ready = false` and reconnect explicitly.
    pub close_clients_on_upstream_disconnect: bool,
}

impl Default for HubConfig {
    fn default() -> Self {
        Self {
            upstream_url: crate::config::HL_WS_URL.to_string(),
            upstream_sockets: 2,
            ping_sec: 5.0,
            data_timeout_sec: 60.0,
            status_interval_sec: 60.0,
            close_clients_on_upstream_disconnect: false,
        }
    }
}

enum UpstreamCmd {
    Subscribe(SubKey),
    Unsubscribe(SubKey),
}

struct HubShared {
    router: HubRouter,
    client_txs: HashMap<ClientId, mpsc::Sender<String>>,
    shard_txs: Vec<mpsc::UnboundedSender<UpstreamCmd>>,
    shard_connected: Vec<bool>,
    next_client_id: ClientId,
    frames_relayed: u64,
    slow_drops: u64,
}

impl HubShared {
    fn fan_out(&mut self, raw: &str) {
        let Some((_key, recipients)) = self.router.on_upstream_frame(raw) else {
            return;
        };
        let mut slow_clients = Vec::new();
        for cid in recipients {
            if let Some(tx) = self.client_txs.get(&cid) {
                match tx.try_send(raw.to_string()) {
                    Ok(()) => self.frames_relayed += 1,
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        self.slow_drops += 1;
                        slow_clients.push(cid);
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        slow_clients.push(cid);
                    }
                }
            }
        }
        for cid in slow_clients {
            log_warning!(FEEDS, "[HL-HUB] disconnecting slow/closed client %d", cid as i64);
            self.disconnect_client(cid);
        }
    }

    fn disconnect_client(&mut self, cid: ClientId) {
        self.client_txs.remove(&cid);
        let unsubs = self.router.remove_client(cid);
        for (shard, key) in unsubs {
            if let Some(tx) = self.shard_txs.get(shard) {
                let _ = tx.send(UpstreamCmd::Unsubscribe(key));
            }
        }
    }
}

/// Handle returned after binding the hub TCP listener (useful in tests to read the bound address).
pub struct BoundHub {
    pub local_addr: SocketAddr,
    listener: TcpListener,
    cfg: HubConfig,
    connector: SharedConnector,
}

impl BoundHub {
    pub async fn bind(listen_addr: &str, cfg: HubConfig, connector: SharedConnector) -> std::io::Result<Self> {
        let listener = TcpListener::bind(listen_addr).await?;
        let local_addr = listener.local_addr()?;
        Ok(Self { local_addr, listener, cfg, connector })
    }

    /// Run the hub on the current `LocalSet` until `stop` is set.
    pub async fn run(self, stop: Rc<Event>) {
        let num_shards = self.cfg.upstream_sockets.max(1);
        let mut shard_txs = Vec::with_capacity(num_shards);
        let mut shard_rxs = Vec::with_capacity(num_shards);
        for _ in 0..num_shards {
            let (tx, rx) = mpsc::unbounded_channel();
            shard_txs.push(tx);
            shard_rxs.push(rx);
        }
        let shared = Rc::new(RefCell::new(HubShared {
            router: HubRouter::new(num_shards),
            client_txs: HashMap::new(),
            shard_txs,
            shard_connected: vec![false; num_shards],
            next_client_id: 1,
            frames_relayed: 0,
            slow_drops: 0,
        }));

        log_info!(
            FEEDS,
            "[HL-HUB] listening on ws://%s -> %s (%d upstream shards)",
            self.local_addr.to_string(),
            self.cfg.upstream_url.as_str(),
            num_shards as i64
        );

        let mut shard_tasks = Vec::with_capacity(num_shards);
        for (shard_id, rx) in shard_rxs.into_iter().enumerate() {
            let shared_c = Rc::clone(&shared);
            let cfg_c = self.cfg.clone();
            let conn_c = Rc::clone(&self.connector);
            let stop_c = Rc::clone(&stop);
            shard_tasks.push(tokio::task::spawn_local(run_upstream_shard(
                shard_id, rx, shared_c, cfg_c, conn_c, stop_c,
            )));
        }

        let status_task = if self.cfg.status_interval_sec > 0.0 {
            let shared_c = Rc::clone(&shared);
            let stop_c = Rc::clone(&stop);
            let interval = self.cfg.status_interval_sec;
            Some(tokio::task::spawn_local(async move {
                let mut prev_frames: u64 = 0;
                while !stop_c.is_set() {
                    stop_c.wait_timeout(interval).await;
                    if stop_c.is_set() {
                        break;
                    }
                    let st = shared_c.borrow();
                    let delta = st.frames_relayed.saturating_sub(prev_frames);
                    prev_frames = st.frames_relayed;
                    let up = st.shard_connected.iter().filter(|&&b| b).count();
                    log_info!(
                        FEEDS,
                        "[HL-HUB] status: clients=%d subs=%d shards_up=%d/%d relayed=%d (%.1f/s) slow_drops=%d",
                        st.router.client_count() as i64,
                        st.router.subscription_count() as i64,
                        up as i64,
                        st.shard_connected.len() as i64,
                        st.frames_relayed as i64,
                        delta as f64 / interval.max(1e-6),
                        st.slow_drops as i64
                    );
                }
            }))
        } else {
            None
        };

        let mut client_tasks = Vec::new();
        loop {
            tokio::select! {
                _ = stop.wait() => break,
                res = self.listener.accept() => {
                    match res {
                        Ok((stream, peer)) => {
                            let _ = stream.set_nodelay(true);
                            let shared_c = Rc::clone(&shared);
                            let stop_c = Rc::clone(&stop);
                            client_tasks.push(tokio::task::spawn_local(handle_client(
                                stream, peer, shared_c, stop_c,
                            )));
                            // Prune finished client handles so Vec stays bounded.
                            client_tasks.retain(|h: &tokio::task::JoinHandle<()>| !h.is_finished());
                        }
                        Err(e) => {
                            log_warning!(FEEDS, "[HL-HUB] accept error: %s", e.to_string());
                            sync::sleep(0.1).await;
                        }
                    }
                }
            }
        }

        // Graceful shutdown
        shared.borrow_mut().client_txs.clear();
        for h in &client_tasks {
            h.abort();
        }
        for h in client_tasks {
            let _ = h.await;
        }
        if let Some(h) = status_task {
            let _ = h.await;
        }
        for h in shard_tasks {
            let _ = h.await;
        }
        log_info!(FEEDS, "[HL-HUB] shutdown complete");
    }
}

async fn handle_client(
    stream: TcpStream,
    peer: SocketAddr,
    shared: Rc<RefCell<HubShared>>,
    stop: Rc<Event>,
) {
    let ws_cfg = WebSocketConfig::default()
        .max_message_size(Some(crate::feeds::WS_MAX_SIZE))
        .max_frame_size(Some(crate::feeds::WS_MAX_SIZE));
    let mut ws = match tokio_tungstenite::accept_async_with_config(stream, Some(ws_cfg)).await {
        Ok(ws) => ws,
        Err(e) => {
            log_warning!(FEEDS, "[HL-HUB] client %s handshake failed: %s", peer.to_string(), e.to_string());
            return;
        }
    };

    let (tx, mut rx) = mpsc::channel::<String>(CLIENT_QUEUE_CAP);
    let cid = {
        let mut st = shared.borrow_mut();
        let cid = st.next_client_id;
        st.next_client_id += 1;
        st.router.add_client(cid);
        st.client_txs.insert(cid, tx);
        cid
    };
    log_info!(FEEDS, "[HL-HUB] client %d connected (%s)", cid as i64, peer.to_string());

    loop {
        tokio::select! {
            _ = stop.wait() => {
                let _ = ws.close(None).await;
                break;
            }
            out = rx.recv() => {
                match out {
                    Some(frame) => {
                        if ws.send(Message::text(frame)).await.is_err() {
                            break;
                        }
                    }
                    None => {
                        let _ = ws.close(None).await;
                        break;
                    }
                }
            }
            item = ws.next() => {
                match item {
                    None | Some(Err(_)) | Some(Ok(Message::Close(_))) => break,
                    Some(Ok(Message::Ping(payload))) => {
                        if ws.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Pong(_))) | Some(Ok(Message::Frame(_))) => {}
                    Some(Ok(Message::Text(t))) => {
                        if !process_client_text(cid, t.as_str(), &mut ws, &shared).await {
                            break;
                        }
                    }
                    Some(Ok(Message::Binary(b))) => {
                        if let Ok(s) = std::str::from_utf8(&b) {
                            if !process_client_text(cid, s, &mut ws, &shared).await {
                                break;
                            }
                        }
                    }
                }
            }
        }
    }

    shared.borrow_mut().disconnect_client(cid);
    log_info!(FEEDS, "[HL-HUB] client %d disconnected", cid as i64);
}

async fn process_client_text(
    cid: ClientId,
    raw: &str,
    ws: &mut tokio_tungstenite::WebSocketStream<TcpStream>,
    shared: &Rc<RefCell<HubShared>>,
) -> bool {
    match parse_client_frame(raw) {
        ClientMsg::Ping => ws.send(Message::text(APP_PONG)).await.is_ok(),
        ClientMsg::Subscribe { key, raw_subscription } => {
            let outcome = {
                let mut st = shared.borrow_mut();
                let outcome = st.router.subscribe(cid, key);
                if let Some((shard, ref up_key)) = outcome.upstream_subscribe {
                    if let Some(tx) = st.shard_txs.get(shard) {
                        let _ = tx.send(UpstreamCmd::Subscribe(up_key.clone()));
                    }
                }
                outcome
            };
            let ack = subscription_response_frame("subscribe", &raw_subscription);
            if ws.send(Message::text(ack)).await.is_err() {
                return false;
            }
            if let Some(cached) = outcome.cached_frame {
                if ws.send(Message::text(cached)).await.is_err() {
                    return false;
                }
            }
            true
        }
        ClientMsg::Unsubscribe { key } => {
            let mut st = shared.borrow_mut();
            if let Some((shard, up_key)) = st.router.unsubscribe(cid, &key) {
                if let Some(tx) = st.shard_txs.get(shard) {
                    let _ = tx.send(UpstreamCmd::Unsubscribe(up_key));
                }
            }
            true
        }
        ClientMsg::Unsupported(reason) => {
            log_warning!(FEEDS, "[HL-HUB] client %d ignored frame: %s", cid as i64, reason.as_str());
            true
        }
    }
}

async fn run_upstream_shard(
    shard_id: usize,
    mut cmd_rx: mpsc::UnboundedReceiver<UpstreamCmd>,
    shared: Rc<RefCell<HubShared>>,
    cfg: HubConfig,
    connector: SharedConnector,
    stop: Rc<Event>,
) {
    let mut backoff = Backoff::default();
    while !stop.is_set() {
        // Stay idle (0 upstream sockets) until this shard has at least one active subscription.
        while shared.borrow().router.shard_subscriptions(shard_id).is_empty() {
            tokio::select! {
                _ = stop.wait() => return,
                cmd = cmd_rx.recv() => {
                    if cmd.is_none() {
                        return;
                    }
                }
            }
        }
        // Drain any burst of queued commands; we replay the full authoritative `shard_subscriptions`
        // snapshot right after connecting.
        while cmd_rx.try_recv().is_ok() {}

        let ws_res = tokio::select! {
            _ = stop.wait() => return,
            r = connector.connect(&cfg.upstream_url) => r,
        };
        let mut ws = match ws_res {
            Ok(ws) => ws,
            Err(e) => {
                log_warning!(
                    FEEDS,
                    "[HL-HUB/shard-%d] upstream connect failed: %s — reconnect in %.0fs",
                    shard_id as i64,
                    e.to_string(),
                    backoff.current
                );
                let secs = backoff.next_sleep();
                stop.wait_timeout(secs).await;
                continue;
            }
        };

        let initial_subs = shared.borrow().router.shard_subscriptions(shard_id);
        log_info!(
            FEEDS,
            "[HL-HUB/shard-%d] connected (%s), subscribing %d feeds",
            shard_id as i64,
            cfg.upstream_url.as_str(),
            initial_subs.len() as i64
        );
        shared.borrow_mut().shard_connected[shard_id] = true;

        let mut send_err: Option<String> = None;
        for key in &initial_subs {
            if let Err(e) = ws.send(key.subscribe_frame()).await {
                send_err = Some(e.to_string());
                break;
            }
        }

        if send_err.is_none() {
            let ping_every = Duration::from_secs_f64(cfg.ping_sec.max(0.5));
            let mut next_ping = Instant::now() + ping_every;
            let mut last_data_ts = crate::clock::now();

            loop {
                tokio::select! {
                    _ = stop.wait() => {
                        ws.close().await;
                        shared.borrow_mut().shard_connected[shard_id] = false;
                        return;
                    }
                    r = ws.recv() => {
                        match r {
                            Ok(WsRecv::ClosedOk) => {
                                log_warning!(FEEDS, "[HL-HUB/shard-%d] upstream closed cleanly — reconnecting", shard_id as i64);
                                break;
                            }
                            Ok(WsRecv::Text(raw)) => {
                                backoff.reset();
                                if classify_upstream_frame(&raw).is_some() {
                                    last_data_ts = crate::clock::now();
                                }
                                shared.borrow_mut().fan_out(&raw);
                            }
                            Err(e) => {
                                send_err = Some(e.to_string());
                                break;
                            }
                        }
                    }
                    cmd = cmd_rx.recv() => {
                        match cmd {
                            Some(UpstreamCmd::Subscribe(key)) => {
                                // Only send if still subscribed (client might have disconnected already).
                                let still_active = shared.borrow().router.shard_subscriptions(shard_id).contains(&key);
                                if still_active {
                                    if let Err(e) = ws.send(key.subscribe_frame()).await {
                                        send_err = Some(e.to_string());
                                        break;
                                    }
                                }
                            }
                            Some(UpstreamCmd::Unsubscribe(key)) => {
                                if let Err(e) = ws.send(key.unsubscribe_frame()).await {
                                    send_err = Some(e.to_string());
                                    break;
                                }
                            }
                            None => {
                                ws.close().await;
                                shared.borrow_mut().shard_connected[shard_id] = false;
                                return;
                            }
                        }
                    }
                    _ = tokio::time::sleep_until(next_ping) => {
                        let has_subs = !shared.borrow().router.shard_subscriptions(shard_id).is_empty();
                        if has_subs && cfg.data_timeout_sec > 0.0 && (crate::clock::now() - last_data_ts > cfg.data_timeout_sec) {
                            send_err = Some(format!("no upstream book data for {:.0}s", cfg.data_timeout_sec));
                            break;
                        }
                        if let Err(e) = ws.send(APP_PING.to_string()).await {
                            send_err = Some(e.to_string());
                            break;
                        }
                        next_ping = Instant::now() + ping_every;
                    }
                }
            }
        }

        ws.close().await;
        let reason = send_err.as_deref().unwrap_or("clean close");
        let (active_subs, affected_clients) = {
            let mut st = shared.borrow_mut();
            st.shard_connected[shard_id] = false;
            st.router.on_upstream_disconnect(shard_id);
            let subs = st.router.shard_subscriptions(shard_id).len();
            let affected = st.router.shard_clients(shard_id);
            if cfg.close_clients_on_upstream_disconnect {
                for &cid in &affected {
                    // Dropping the sender causes `handle_client` to close the downstream WS cleanly.
                    st.client_txs.remove(&cid);
                }
            }
            (subs, affected.len())
        };
        log_warning!(
            FEEDS,
            "[HL-HUB/shard-%d] upstream disconnected (%s): cleared cached snapshots for %d subs (%d clients affected, close_clients=%s) — reconnect in %.0fs",
            shard_id as i64,
            reason,
            active_subs as i64,
            affected_clients as i64,
            if cfg.close_clients_on_upstream_disconnect { "true" } else { "false" },
            backoff.current
        );
        if stop.is_set() {
            return;
        }
        if !shared.borrow().router.shard_subscriptions(shard_id).is_empty() {
            let secs = backoff.next_sleep();
            stop.wait_timeout(secs).await;
        }
    }
}
