//! [integrator] End-to-end SHADOW smoke test for the lead-lag directional module and offline
//! `bbo-<SYM>.csv` replay compatibility suite (`docs/lead-lag-plan.md` §6.3).
//!
//! 1. Full binary startup (`main.rs::run_with`) in `--shadow` mode with `lead_lag.enabled: true`,
//!    `ShadowVenue` wrapping in-process fake venues, `--sim-latency-hedge-ms`, non-zero live chain
//!    positions, and a scripted lead-lag market:
//!    - P0: zero writes to inner venues, zero `start_tasks(live=true)`, `.env` untouched, no file
//!      created or changed outside `--log-dir`.
//!    - Functional: standalone simulation (mirror disabled), startup & periodic reconcile never
//!      overwrite simulated positions with chain state, hard limits clamp `lead_lag` caps, follower
//!      opens and takes profit with `reduce-only` while the leader sees zero orders, `ll-trades-rs`
//!      CSV carries entry-snapshot & latency columns, clean exit code 0.
//! 2. Shutdown flatten under `ShadowVenue` (`flatten_on_shutdown: true`).
//! 3. Offline 9-column `bbo-<SYM>.csv` replay helper tested against both an embedded real recorded
//!    slice (`tests/fixtures/bbo_nvda_sample.csv`) and a high-frequency synthetic lead-lag CSV.

#[allow(dead_code, unused_imports)]
#[path = "../src/main.rs"]
mod main_bin;

use clap::Parser;
use entropy_arb_rs::book::{OrderBook, RawLevel, SharedBook};
use entropy_arb_rs::clock::{self, TestClock};
use entropy_arb_rs::config::{self, ConfVenueKind, Config, EnvSource, LeadLagConf, VenueConf};
use entropy_arb_rs::engine::trades_csv::CSV_HEADER;
use entropy_arb_rs::engine::{Engine, PathPlan, RunMode};
use entropy_arb_rs::lead_lag::cost::{self, CostParams};
use entropy_arb_rs::lead_lag::estimator::{EstimatorSnapshot, LeadLagEstimator};
use entropy_arb_rs::lead_lag::signal::{self, EntryCtx, EntryOutcome};
use entropy_arb_rs::lead_lag::state::TRADE_HEADER;
use entropy_arb_rs::lead_lag::{BookSample, LeadLagPlan, PriceSource, SkipReason};
use entropy_arb_rs::pyfmt;
use entropy_arb_rs::recorder::HEADER as MINUTES_HEADER;
use entropy_arb_rs::shadow::{ShadowVenue, SimParams};
use entropy_arb_rs::sync::{spawn_named, Event, NamedTask};
use entropy_arb_rs::venue::{
    FrameStamp, Leg, MarginSnap, NotifyFn, SendResult, TerminalInfo, Venue, VenueError, VenueId,
    VenueKind,
};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::rc::Rc;
use std::sync::atomic::{AtomicU32, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

/// Serialize tests that touch process-global logger / cwd / clock / atomic counters.
static SERIAL: Mutex<()> = Mutex::new(());

/// Writes that reached a fake venue (must stay 0: ShadowVenue intercepts all of them).
static WRITES_REACHED_INNER: AtomicU32 = AtomicU32::new(0);
/// `start_tasks(live = true)` calls that reached a fake venue (must stay 0).
static LIVE_STREAMS_REQUESTED: AtomicU32 = AtomicU32::new(0);

/// Scripted market phases driven by the `on_engine` controller:
/// 0 = quiet warm-up (both 100.00), 1 = leader jumps +15 bps (E 100.15, H 100.00),
/// 2 = follower catches up +12 bps (E 100.15, H 100.12 -> TakeProfit).
struct ScriptedFakeVenue {
    id: VenueId,
    kind: VenueKind,
    conf: VenueConf,
    book: SharedBook,
    size_decimals: u32,
    min_base: f64,
    phase: Arc<AtomicU8>,
    /// Non-zero live chain position reported by public reads (must NEVER leak into lead-lag shadow).
    chain_pos: f64,
}

impl ScriptedFakeVenue {
    fn make(id: VenueId, conf: &VenueConf, phase: Arc<AtomicU8>, chain_pos: f64) -> Rc<dyn Venue> {
        let (kind, size_decimals, min_base) = match conf.kind {
            ConfVenueKind::Hl => (VenueKind::Hl, 2, 0.01),
            _ => (VenueKind::Lighter, 2, 0.01),
        };
        Rc::new(ScriptedFakeVenue {
            id,
            kind,
            conf: conf.clone(),
            book: OrderBook::shared(),
            size_decimals,
            min_base,
            phase,
            chain_pos,
        })
    }

    fn write_reached(&self, what: &str) -> VenueError {
        WRITES_REACHED_INNER.fetch_add(1, Ordering::SeqCst);
        VenueError::runtime(format!(
            "P0 violation: {what} reached the inner venue in SHADOW mode"
        ))
    }

    fn leg(&self) -> Leg {
        Leg::flat(self.kind.as_str(), &self.conf.symbol, 0.05, 0.0)
    }

    fn levels_for(id: VenueId, phase: u8) -> (Vec<RawLevel>, Vec<RawLevel>) {
        let (bid, ask) = match (id, phase) {
            (VenueId::Entropy, 0) => ("99.995", "100.005"),
            (VenueId::Entropy, 1 | 2) => ("100.145", "100.155"),
            (VenueId::Hedge, 0 | 1) => ("99.995", "100.005"),
            (VenueId::Hedge, _) => ("100.115", "100.125"),
            _ => ("99.995", "100.005"),
        };
        let b2 = format!("{:.3}", bid.parse::<f64>().unwrap() - 0.01);
        let a2 = format!("{:.3}", ask.parse::<f64>().unwrap() + 0.01);
        (
            vec![RawLevel::new(bid, "50.00"), RawLevel::new(&b2, "200.00")],
            vec![RawLevel::new(ask, "50.00"), RawLevel::new(&a2, "200.00")],
        )
    }
}

#[async_trait::async_trait(?Send)]
impl Venue for ScriptedFakeVenue {
    fn id(&self) -> VenueId {
        self.id
    }
    fn name(&self) -> &str {
        &self.conf.label
    }
    fn kind(&self) -> VenueKind {
        self.kind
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
        self.size_decimals
    }
    fn min_base(&self) -> f64 {
        self.min_base
    }
    fn min_quote(&self) -> f64 {
        10.0
    }
    fn book(&self) -> SharedBook {
        Rc::clone(&self.book)
    }
    async fn load_market(&self) -> Result<(), VenueError> {
        Ok(())
    }
    fn init_signer(&self) -> Result<(), VenueError> {
        Err(self.write_reached("init_signer"))
    }
    async fn verify_identity(&self) -> Result<(), VenueError> {
        Err(self.write_reached("verify_identity"))
    }
    async fn set_leverage(&self, _lev: u32) -> Result<(), VenueError> {
        Err(self.write_reached("set_leverage"))
    }
    fn leverage_pending(&self) -> Option<u32> {
        None
    }
    fn start_tasks(&self, feed_stop: Rc<Event>, notify: NotifyFn, live: bool) -> Vec<NamedTask> {
        if live {
            LIVE_STREAMS_REQUESTED.fetch_add(1, Ordering::SeqCst);
        }
        let book = Rc::clone(&self.book);
        let phase = Arc::clone(&self.phase);
        let (id, kind) = (self.id, self.kind);
        let name = if id == VenueId::Entropy {
            "ll-book-entropy"
        } else {
            "ll-book-hedge"
        };
        vec![spawn_named(name, async move {
            let mut n: i64 = 0;
            while !feed_stop.is_set() {
                n += 1;
                let now = clock::now();
                let (bids, asks) = ScriptedFakeVenue::levels_for(id, phase.load(Ordering::SeqCst));
                let ex_ts = {
                    let mut b = book.borrow_mut();
                    match kind {
                        VenueKind::Hl => {
                            let ms = (now * 1000.0) as i64 + n;
                            b.apply_hl(&bids, &asks, ms).map(|_| Some(ms))
                        }
                        VenueKind::Lighter => {
                            b.apply_lighter(Some(&bids), Some(&asks), true).map(|_| None)
                        }
                    }
                };
                if let Ok(ex_ts_ms) = ex_ts {
                    notify(FrameStamp {
                        venue: id,
                        recv_ts: now,
                        ex_ts_ms,
                    });
                }
                if feed_stop.wait_timeout(0.04).await {
                    break;
                }
            }
        })]
    }
    fn ready_to_trade(&self) -> bool {
        // ShadowVenue must answer `true` itself (CH-2).
        false
    }
    fn px_round(&self, px: f64, round_up: bool) -> f64 {
        let dec = match self.kind {
            VenueKind::Hl => pyfmt::hl_price_decimals(px, self.size_decimals),
            VenueKind::Lighter => 4,
        };
        pyfmt::px_round_grid(px, dec, round_up)
    }
    async fn send_taker(
        &self,
        _is_buy: bool,
        _qty: f64,
        _limit_px: f64,
        _reduce_only: bool,
    ) -> Result<SendResult, VenueError> {
        Err(self.write_reached("send_taker"))
    }
    async fn fetch_position(&self) -> Result<f64, VenueError> {
        Ok(self.chain_pos)
    }
    async fn fetch_margin(&self) -> Result<Option<MarginSnap>, VenueError> {
        Ok(Some(MarginSnap {
            leg: self.leg(),
            free: 2_000.0,
            equity: 2_000.0,
            ts: clock::now(),
        }))
    }
    async fn fetch_equity(&self) -> Result<Option<(f64, Option<f64>)>, VenueError> {
        Ok(Some((2_000.0, Some(2_000.0))))
    }
    async fn add_isolated_margin(&self, _usd: f64) -> Result<(), VenueError> {
        Err(self.write_reached("add_isolated_margin"))
    }
    async fn entry_px(&self) -> Result<Option<f64>, VenueError> {
        Ok(None)
    }
    fn late_settlement(&self, _coi: i64) -> Option<TerminalInfo> {
        None
    }
    async fn warm_http(&self) {}
    async fn close(&self) {}
}

/// Every file under `root` (relative path -> (len, mtime)).
fn tree(root: &Path) -> BTreeMap<PathBuf, (u64, Option<SystemTime>)> {
    fn walk(base: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, (u64, Option<SystemTime>)>) {
        let Ok(rd) = std::fs::read_dir(dir) else {
            return;
        };
        for e in rd.flatten() {
            let p = e.path();
            let Ok(md) = std::fs::symlink_metadata(&p) else {
                continue;
            };
            let rel = p
                .strip_prefix(base)
                .map(|r| r.to_path_buf())
                .unwrap_or_else(|_| p.clone());
            if md.is_dir() {
                out.insert(rel.join(""), (0, None));
                walk(base, &p, out);
            } else {
                out.insert(rel, (md.len(), md.modified().ok()));
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

fn write_file(p: &Path, text: &str) {
    if let Some(d) = p.parent() {
        std::fs::create_dir_all(d).expect("mkdir");
    }
    std::fs::write(p, text).expect("write");
}

const SHADOW_LL_YAML: &str = "\
thresholds: {midline_bps: 0.0, upper_bps: 30.0, lower_bps: 30.0, no_loss_exit: true}
entropy: {dex: io, taker_fee_bps: 0.9, maker_fee_bps: 0.0, max_position_usd: 1500, max_orders_per_min: 120}
hedge:   {taker_fee_bps: 0.5, maker_fee_bps: 0.0, max_position_usd: 1500, max_orders_per_min: 60}
sizing:  {take_fraction: 0.5, max_order_notional_usd: 100, min_order_notional_usd: 10, dynamic: false, weights_file: weights.yaml}
execution: {leverage: 3, staleness_sec: 10.0, entropy_data_gap_sec: 8.0, hedge_data_gap_sec: 6.0, data_lag_sec: 2.0, reconcile_sec: 0.5, no_open_windows_et: \"\", no_trade_windows_et: \"\"}
recorder: {enabled: false, csv: logs/minutes.csv}
logging: {level: INFO, status_interval_sec: 30.0, trades_csv: logs/trades.csv, dashboard: false, file: logs/engine.log}
risk: {enabled: true, gate_fail_closed: true, min_open_distance: 0.10, reserve_usd: 20, hedge_reserve_usd: 20}
lead_lag:
  enabled: true
  leader_mode: \"entropy\"
  price_source: \"mid\"
  stats_window_sec: 4.0
  basis_window_sec: 30.0
  grid_ms: 100
  max_lag_sec: 0.5
  stats_refresh_sec: 0.25
  min_grid_samples: 6
  min_basis_samples: 2
  require_empirical_edge: false
  impulse_window_sec: 0.6
  min_impulse_bps: 5.0
  min_impulse_zscore: 0.0
  signal_persist_sec: 0.10
  min_disloc_bps: 4.0
  min_net_edge_bps: 2.0
  latency_slip_buffer_bps: 0.5
  entry_slippage_bps: 3.0
  max_position_usd: 2000.0
  max_order_notional_usd: 100.0
  min_hold_sec: 0.20
  max_hold_sec: 10.0
  take_profit_bps: 12.0
  tp_capture_frac: 0.75
  min_tp_bps: 1.5
  converge_exit_bps: 1.0
  leader_reversal_stop_bps: 5.0
  leader_retrace_stop_bps: 6.0
  disloc_vanish_bps: 0.5
  adverse_stop_bps: 10.0
  exit_slippage_bps: 4.0
  stop_slippage_bps: 15.0
  max_exit_slippage_bps: 50.0
  exit_retry_sec: 0.20
  leader_stale_exit_sec: 5.0
  post_trade_cooldown_sec: 1.0
  post_loss_cooldown_sec: 5.0
  daily_loss_stop_usd: 50.0
  flatten_on_shutdown: true
";

#[test]
fn shadow_lead_lag_end_to_end_against_fake_feeds() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    clock::reset_clock();
    WRITES_REACHED_INNER.store(0, Ordering::SeqCst);
    LIVE_STREAMS_REQUESTED.store(0, Ordering::SeqCst);

    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let root = std::env::temp_dir().join(format!(
        "m-ll-shadow-{}-{}",
        std::process::id(),
        nanos
    ));
    let (live, cfgdir, logs, cwd) = (
        root.join("live"),
        root.join("cfg"),
        root.join("logs"),
        root.join("cwd"),
    );
    std::fs::create_dir_all(&cwd).expect("mkdir cwd");

    let deploy = manifest.join("tests/fixtures/example");
    write_file(&cfgdir.join("config-TKN.yaml"), SHADOW_LL_YAML);
    write_file(
        &cfgdir.join("hard_limits.yaml"),
        &std::fs::read_to_string(deploy.join("hard_limits.yaml")).expect("hard limits"),
    );
    write_file(
        &live.join("weights.yaml"),
        &std::fs::read_to_string(deploy.join("weights.yaml")).expect("weights"),
    );
    // Poison .env in cwd: SHADOW must never open or parse it.
    write_file(
        &cwd.join(".env"),
        "HL_PRIVATE_KEY=0xdeadbeef\nLIGHTER_API_KEY_PRIVATE_KEY=deadbeef\n",
    );
    // Live bot files with a non-zero live lot: standalone lead-lag shadow must ignore them.
    let now = clock::now();
    let mut minutes = MINUTES_HEADER.join(",") + "\r\n";
    let m0 = (now / 60.0) as i64 - 5;
    for k in 0..5 {
        let row: Vec<String> = MINUTES_HEADER
            .iter()
            .map(|h| match *h {
                "minute_ts" => ((m0 + k) * 60).to_string(),
                "time_utc" => "2026-12-02T00:00:00".to_string(),
                _ => "0".to_string(),
            })
            .collect();
        minutes.push_str(&(row.join(",") + "\r\n"));
    }
    write_file(&live.join("logs/minutes-L-TKN.csv"), &minutes);
    write_file(
        &live.join("logs/lots-TKN.json"),
        "{\"side\": 1, \"lots\": [{\"qty\": 7.5, \"ep\": 100.0, \"hp\": 100.0}]}",
    );
    write_file(&live.join("logs/trades-TKN.csv"), &(CSV_HEADER.join(",") + "\r\n"));

    let before_root: Vec<PathBuf> = tree(&root).into_keys().collect();
    let before_live = tree(&live);
    let before_cfg = tree(&cfgdir);
    let before_cwd = tree(&cwd);
    assert!(!logs.exists());

    let prev_cwd = std::env::current_dir().ok();
    std::env::set_current_dir(&cwd).expect("chdir");

    let args: Vec<String> = vec![
        "entropy-arb-rs".into(),
        "--symbol".into(),
        "TKN".into(),
        "--hedge".into(),
        "lighter".into(),
        "--config".into(),
        cfgdir.join("config-TKN.yaml").display().to_string(),
        "--log-dir".into(),
        logs.display().to_string(),
        "--live-dir".into(),
        live.display().to_string(),
        "--hl-address".into(),
        "0x00000000000000000000000000000000000000a1".into(),
        "--lighter-account-index".into(),
        "4242".into(),
        "--hard-limits".into(),
        cfgdir.join("hard_limits.yaml").display().to_string(),
        "--sim-latency-hedge-ms".into(),
        "15".into(),
        "--lighter-signer".into(),
        root.join("no-such-signer.so").display().to_string(),
    ];
    let cli = main_bin::Cli::try_parse_from(&args).expect("cli");
    let mode = main_bin::mode_from_cli(&cli).expect("mode");
    assert_eq!(mode, RunMode::Shadow);

    let phase = Arc::new(AtomicU8::new(0));
    let phase_mk = Arc::clone(&phase);
    let phase_ctl = Arc::clone(&phase);
    let open_pos_preserved = Arc::new(AtomicU8::new(0));
    let open_pos_ctl = Arc::clone(&open_pos_preserved);

    let hooks = main_bin::Hooks {
        make_venue: Some(Box::new(move |id: VenueId, conf: &VenueConf, _cfg: &Config| {
            // Report non-zero live chain positions (7.5) to verify shadow isolation.
            Ok(ScriptedFakeVenue::make(id, conf, Arc::clone(&phase_mk), 7.5))
        })),
        on_engine: Some(Box::new(move |eng: &Rc<Engine>| {
            let eng = Rc::clone(eng);
            tokio::task::spawn_local(async move {
                // 1. Wait for warm-up (basis_samples >= 2, grid_samples >= 6).
                let start = tokio::time::Instant::now();
                while start.elapsed() < Duration::from_secs(4) {
                    if eng.ll.borrow().estimator.warm(&eng.ll_conf()) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                // 2. Trigger a +15 bps impulse on the leader (Entropy).
                phase_ctl.store(1, Ordering::SeqCst);
                let t_imp = tokio::time::Instant::now();
                while t_imp.elapsed() < Duration::from_secs(3) {
                    if eng.ll.borrow().pos.is_some() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(30)).await;
                }
                // 3. Hold across >1 reconcile_sec (0.5 s) tick while simulated position is open.
                let pos_snap = eng.ll.borrow().pos.clone();
                if let Some(p0) = pos_snap {
                    tokio::time::sleep(Duration::from_millis(750)).await;
                    let still_same = eng
                        .ll
                        .borrow()
                        .pos
                        .as_ref()
                        .is_some_and(|p1| p1.id == p0.id && (p1.qty - p0.qty).abs() < 1e-12);
                    let entropy_still_zero =
                        eng.st.borrow().v[VenueId::Entropy.idx()].position.abs() < 1e-12;
                    let hedge_matches_sim =
                        (eng.st.borrow().v[VenueId::Hedge.idx()].position - p0.qty).abs() < 1e-9;
                    if still_same && entropy_still_zero && hedge_matches_sim {
                        open_pos_ctl.store(1, Ordering::SeqCst);
                    }
                }
                // 4. Follower catches up -> TakeProfit close.
                phase_ctl.store(2, Ordering::SeqCst);
                let t_tp = tokio::time::Instant::now();
                while t_tp.elapsed() < Duration::from_secs(3) {
                    let done = {
                        let ll = eng.ll.borrow();
                        ll.trades >= 1 && ll.pos.is_none()
                    };
                    if done {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(30)).await;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
                eng.request_stop();
            });
        })),
    };
    let code = main_bin::run_with(cli, mode, hooks);
    if let Some(p) = prev_cwd {
        let _ = std::env::set_current_dir(p);
    }

    let log_path = logs.join("engine-rs-TKN.log");
    let log = std::fs::read_to_string(&log_path).unwrap_or_default();
    assert_eq!(
        format!("{code:?}"),
        format!("{:?}", ExitCode::SUCCESS),
        "exit code; log:\n{log}"
    );

    // ---- P0 security invariants
    assert_eq!(
        WRITES_REACHED_INNER.load(Ordering::SeqCst),
        0,
        "an exchange write reached the inner venue; log:\n{log}"
    );
    assert_eq!(
        LIVE_STREAMS_REQUESTED.load(Ordering::SeqCst),
        0,
        "start_tasks(live=true) reached the inner venue"
    );

    // ---- Standalone lead-lag shadow isolation & lifecycle
    assert_eq!(
        open_pos_preserved.load(Ordering::SeqCst),
        1,
        "simulated position must survive reconcile ticks without chain overwrite; log:\n{log}"
    );
    assert!(log.contains("[SHADOW] no exchange writes"), "log:\n{log}");
    assert!(
        log.contains("[SHADOW] lead-lag standalone simulation (mirror disabled)"),
        "standalone banner missing; log:\n{log}"
    );
    assert!(
        log.contains("clamped to the hard limit: lead_lag.max_position_usd 2000 -> 1500"),
        "hard limit clamp on lead_lag missing; log:\n{log}"
    );
    assert!(log.contains("[LL] LEAD-LAG enabled:"), "log:\n{log}");
    assert!(
        log.contains("[LL] midline band task not started"),
        "midline skip log missing; log:\n{log}"
    );
    assert!(
        log.contains("starting positions: ENTROPY=+0 LIGHTER=+0"),
        "shadow startup must not import live chain position 7.5; log:\n{log}"
    );
    assert!(
        log.contains("[SIM] ENTROPY would set leverage 3x isolated"),
        "log:\n{log}"
    );
    assert!(
        log.contains("[SIM] LIGHTER would set leverage 3x isolated"),
        "log:\n{log}"
    );
    assert!(
        log.contains("[LL-OPEN] LIGHTER BUY"),
        "missing [LL-OPEN]; log:\n{log}"
    );
    assert!(
        log.contains("[SIM] LIGHTER BUY"),
        "missing simulated follower buy; log:\n{log}"
    );
    assert!(
        log.contains("[LL-EXIT] LIGHTER reason=take_profit"),
        "missing take_profit exit; log:\n{log}"
    );
    assert!(
        log.contains("[LL-CLOSE] LIGHTER SELL"),
        "missing [LL-CLOSE]; log:\n{log}"
    );
    assert!(
        log.lines()
            .any(|l| l.contains("[SIM] LIGHTER SELL") && l.contains("reduce-only")),
        "missing simulated reduce-only follower close; log:\n{log}"
    );
    assert!(
        !log.contains("[SIM] ENTROPY BUY") && !log.contains("[SIM] ENTROPY SELL"),
        "leader venue must NEVER receive an order; log:\n{log}"
    );
    assert!(
        !log.contains("[MIRROR] started"),
        "mirror must stay disabled in standalone lead-lag shadow; log:\n{log}"
    );
    assert!(log.contains("shutdown — "), "missing shutdown line; log:\n{log}");
    assert!(!log.contains("Traceback"), "unexpected traceback; log:\n{log}");

    // ---- Trade CSV: header + entry snapshot + latency columns
    let csv_path = logs.join("ll-trades-rs-TKN.csv");
    let csv = std::fs::read_to_string(&csv_path).expect("ll-trades-rs-TKN.csv written");
    let mut lines = csv.lines().filter(|l| !l.is_empty());
    assert_eq!(lines.next(), Some(TRADE_HEADER));
    let rows: Vec<Vec<&str>> = lines.map(|l| l.split(',').collect()).collect();
    assert!(!rows.is_empty(), "expected at least one closed trade row");
    let header_cols = TRADE_HEADER.split(',').count();
    for r in &rows {
        assert_eq!(r.len(), header_cols, "column count mismatch: {r:?}");
        assert_eq!(r[2], "entropy", "leader");
        assert_eq!(r[3], "hedge", "follower");
        assert_eq!(r[4], "1", "long follower");
        assert_eq!(r[5], "take_profit", "exit reason");
        let leader_move: f64 = r[10].parse().expect("leader_move_bps");
        let disloc: f64 = r[11].parse().expect("disloc_at_entry_bps");
        let beta: f64 = r[12].parse().expect("est_beta");
        let exp_net: f64 = r[13].parse().expect("exp_net_bps");
        let book_rt: f64 = r[14].parse().expect("book_rt_cost_bps");
        let net_usd: f64 = r[19].parse().expect("net_pnl_usd");
        let book_ts: f64 = r[22].parse().expect("book_update_ts");
        let decided_ts: f64 = r[23].parse().expect("decided_ts");
        assert!(leader_move >= 10.0, "leader_move_bps {leader_move}");
        assert!(disloc >= 10.0, "disloc_at_entry_bps {disloc}");
        assert!(beta > 0.0 && beta <= 1.0, "est_beta {beta}");
        assert!(exp_net > 0.0, "exp_net_bps {exp_net}");
        assert!(book_rt > 0.0, "book_rt_cost_bps {book_rt}");
        assert!(net_usd > 0.0, "expected profitable take-profit, got {net_usd}");
        assert!(
            book_ts > 0.0 && decided_ts >= book_ts && decided_ts - book_ts < 2.0,
            "latency columns book_ts={book_ts} decided_ts={decided_ts}"
        );
    }

    // ---- State file is flat after close
    let state = std::fs::read_to_string(logs.join("ll-state-TKN.json")).expect("ll-state-TKN.json");
    assert_eq!(state.trim(), "null");

    // ---- P0: no file outside --log-dir created or changed
    assert_eq!(tree(&live), before_live, "the live dir changed");
    assert_eq!(tree(&cfgdir), before_cfg, "the config dir changed");
    assert_eq!(tree(&cwd), before_cwd, "the cwd changed");
    let after_root: Vec<PathBuf> = tree(&root).into_keys().collect();
    let new: Vec<&PathBuf> = after_root
        .iter()
        .filter(|p| !before_root.contains(p))
        .collect();
    assert!(!new.is_empty());
    for p in &new {
        assert!(
            p.starts_with("logs"),
            "created outside --log-dir: {}",
            p.display()
        );
        let name = p
            .file_name()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_default();
        assert!(
            !(name.starts_with("console-") && name.ends_with(".log")),
            "console-*.log written: {}",
            p.display()
        );
    }

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn shadow_lead_lag_shutdown_flattens_open_position_without_inner_writes() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    WRITES_REACHED_INNER.store(0, Ordering::SeqCst);

    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let dir = std::env::temp_dir().join(format!(
        "m-ll-shut-{}-{}",
        std::process::id(),
        nanos
    ));
    std::fs::create_dir_all(dir.join("logs")).expect("mkdir");
    let cfg_path = dir.join("cfg.yaml");
    write_file(&cfg_path, SHADOW_LL_YAML);
    let mut cfg = config::load_config(&cfg_path, &EnvSource::None, "TKN", "lighter").expect("cfg");
    cfg.lead_lag.signal_persist_sec = 0.0;
    cfg.lead_lag.min_grid_samples = 1;
    cfg.lead_lag.min_basis_samples = 1;
    cfg.risk.enabled = false;
    let paths = PathPlan::for_mode(RunMode::Shadow, &cfg, &dir.join("live"), &dir.join("logs"))
        .expect("paths");

    let tc = TestClock::new(1_000_000.0);
    clock::set_clock(tc.clone());

    let phase = Arc::new(AtomicU8::new(0));
    let inner_e = ScriptedFakeVenue::make(VenueId::Entropy, &cfg.entropy, Arc::clone(&phase), 5.0);
    let inner_h = ScriptedFakeVenue::make(VenueId::Hedge, &cfg.hedge, Arc::clone(&phase), 5.0);
    let sim = SimParams {
        latency_entropy_sec: 0.0,
        latency_hedge_sec: 0.0,
        feed_age_comp: false,
        virtual_equity_usd: None,
    };
    let e = ShadowVenue::wrap(inner_e, sim);
    let h = ShadowVenue::wrap(inner_h, sim);
    let eng = Engine::new(cfg, RunMode::Shadow, paths.clone(), e, h).expect("engine");
    eng.set_pair_constants();

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("rt");
    let local = tokio::task::LocalSet::new();
    local.block_on(&rt, async {
        eng.ll_init().await;
        let apply = |book: &SharedBook, bid: &str, ask: &str| {
            book.borrow_mut()
                .apply_lighter(
                    Some(&[RawLevel::new(bid, "50.0")]),
                    Some(&[RawLevel::new(ask, "50.0")]),
                    true,
                )
                .expect("apply");
        };
        apply(&eng.entropy().book(), "99.995", "100.005");
        apply(&eng.hedge().book(), "99.995", "100.005");
        for k in 0..=4 {
            let t = 1_000_000.0 + k as f64 * 0.5;
            tc.set_wall(t);
            eng.ll_on_book_update(VenueId::Entropy, t);
            eng.ll_on_book_update(VenueId::Hedge, t);
        }
        // Leader jumps +15 bps -> ShadowVenue opens a simulated long on Hedge.
        tc.set_wall(1_000_002.2);
        apply(&eng.entropy().book(), "100.145", "100.155");
        apply(&eng.hedge().book(), "99.995", "100.005");
        eng.ll_on_book_update(VenueId::Entropy, 1_000_002.2);
        eng.ll_on_book_update(VenueId::Hedge, 1_000_002.2);
        eng.ll_evaluate().await.expect("entry");
        assert!(eng.ll.borrow().pos.is_some(), "position must open in shadow");

        // Graceful shutdown flattens through ShadowVenue without hitting inner venue writes.
        tc.set_wall(1_000_002.5);
        eng.ll_shutdown_flatten().await;
        assert!(eng.ll.borrow().pos.is_none(), "shutdown must flatten");
        assert_eq!(eng.ll.borrow().trades, 1);
    });
    clock::reset_clock();

    assert_eq!(WRITES_REACHED_INNER.load(Ordering::SeqCst), 0);
    let csv = std::fs::read_to_string(&paths.ll_trades_csv).expect("ll trade csv");
    assert!(csv.contains("emergency_circuit"), "{csv}");
    let state = std::fs::read_to_string(&paths.ll_state_json).expect("ll state json");
    assert_eq!(state.trim(), "null");
    let _ = std::fs::remove_dir_all(&dir);
}

// ------------------------------------------------------------------------------------------------
// Offline 9-column `bbo-<SYM>.csv` replay helper + format compatibility tests
// ------------------------------------------------------------------------------------------------

/// One row of the recorded `bbo-<SYM>.csv` format:
/// `ts,e_bid,e_bid_sz,e_ask,e_ask_sz,h_bid,h_bid_sz,h_ask,h_ask_sz`
#[derive(Debug, Clone, Copy)]
struct BboRow {
    ts: f64,
    entropy: BookSample,
    hedge: BookSample,
}

#[derive(Debug, Clone)]
struct ReplaySummary {
    rows_parsed: usize,
    final_stats: EstimatorSnapshot,
    chosen_leader: Option<VenueId>,
    go_signals: usize,
    planned_entries: usize,
    first_plan: Option<LeadLagPlan>,
    avg_book_rt_cost_bps: f64,
    skip_counts: BTreeMap<&'static str, usize>,
}

fn parse_bbo_csv(csv: &str) -> Vec<BboRow> {
    let mut lines = csv.lines().map(str::trim).filter(|l| !l.is_empty());
    let header = lines.next().expect("bbo csv header");
    assert_eq!(
        header,
        "ts,e_bid,e_bid_sz,e_ask,e_ask_sz,h_bid,h_bid_sz,h_ask,h_ask_sz"
    );
    let mut rows = Vec::new();
    for line in lines {
        let cols: Vec<&str> = line.split(',').collect();
        if cols.len() != 9 {
            continue;
        }
        let Ok(ts) = cols[0].parse::<f64>() else {
            continue;
        };
        let Ok(eb) = cols[1].parse::<f64>() else {
            continue;
        };
        let Ok(ebs) = cols[2].parse::<f64>() else {
            continue;
        };
        let Ok(ea) = cols[3].parse::<f64>() else {
            continue;
        };
        let Ok(eas) = cols[4].parse::<f64>() else {
            continue;
        };
        let Ok(hb) = cols[5].parse::<f64>() else {
            continue;
        };
        let Ok(hbs) = cols[6].parse::<f64>() else {
            continue;
        };
        let Ok(ha) = cols[7].parse::<f64>() else {
            continue;
        };
        let Ok(has) = cols[8].parse::<f64>() else {
            continue;
        };
        if !(ts.is_finite() && eb > 0.0 && ea > eb && hb > 0.0 && ha > hb) {
            continue;
        }
        rows.push(BboRow {
            ts,
            entropy: BookSample::new(ts, None, eb, ebs, ea, eas),
            hedge: BookSample::new(ts, None, hb, hbs, ha, has),
        });
    }
    rows
}

/// Offline replay over the 9-column `bbo-<SYM>.csv` format driving `LeadLagEstimator` + `signal` +
/// `cost::plan_lead_lag` (L1 depth from the recorded BBO).
fn replay_bbo_csv(
    csv: &str,
    cfg: &LeadLagConf,
    entropy_fee_bps: f64,
    hedge_fee_bps: f64,
) -> ReplaySummary {
    let rows = parse_bbo_csv(csv);
    let mut est = LeadLagEstimator::new();
    est.set_fee_bps(entropy_fee_bps, hedge_fee_bps);
    let source = PriceSource::parse(&cfg.price_source);
    let mut armed: Option<(f64, i32)> = None;
    let mut chosen_leader: Option<VenueId> = None;
    let mut go_signals = 0usize;
    let mut planned_entries = 0usize;
    let mut first_plan: Option<LeadLagPlan> = None;
    let mut rt_cost_sum = 0.0_f64;
    let mut rt_cost_n = 0usize;
    let mut skip_counts: BTreeMap<&'static str, usize> = BTreeMap::new();

    for r in &rows {
        est.on_book(VenueId::Entropy, r.entropy, cfg);
        est.on_book(VenueId::Hedge, r.hedge, cfg);
        est.maybe_refresh(cfg, r.ts);
        let prev_leader = est.stats.leader;
        let leader = est.choose_leader(cfg, prev_leader);
        chosen_leader = leader;

        // Track real follower L1 round-trip cost (spread + both taker fees) on every row.
        let follower = leader.unwrap_or(VenueId::Entropy).other();
        let (fs, fee) = match follower {
            VenueId::Entropy => (r.entropy, entropy_fee_bps),
            VenueId::Hedge => (r.hedge, hedge_fee_bps),
        };
        let rt_bps = (fs.ask / fs.bid - 1.0) * 1e4 + 2.0 * fee;
        if rt_bps.is_finite() {
            rt_cost_sum += rt_bps;
            rt_cost_n += 1;
        }

        let Some(leader) = leader else {
            armed = None;
            *skip_counts.entry(SkipReason::NoLeader.as_str()).or_insert(0) += 1;
            continue;
        };
        let now_imp = r.ts - cfg.impulse_window_sec;
        let (Some(l_now), Some(l_prev)) = (
            est.latest(leader).map(|s| s.px(source)),
            est.price_at(leader, now_imp, source),
        ) else {
            armed = None;
            *skip_counts.entry(SkipReason::NoImpulse.as_str()).or_insert(0) += 1;
            continue;
        };
        let raw_delta = (l_now / l_prev - 1.0) * 1e4;
        if raw_delta == 0.0 {
            armed = None;
            *skip_counts.entry(SkipReason::NoImpulse.as_str()).or_insert(0) += 1;
            continue;
        }
        let side = if raw_delta > 0.0 { 1 } else { -1 };
        let leader_delta = raw_delta * side as f64;
        let (Some(f_now), Some(f_prev)) = (
            est.latest(follower).map(|s| s.px(source)),
            est.price_at(follower, now_imp, source),
        ) else {
            armed = None;
            continue;
        };
        let follower_delta = (f_now / f_prev - 1.0) * 1e4 * side as f64;
        let extreme = est.extreme_in(leader, now_imp, r.ts, source, side == 1);
        let retrace = match extreme {
            Some(x) if l_prev > 0.0 => {
                if side == 1 {
                    (x - l_now).max(0.0) / l_prev * 1e4
                } else {
                    (l_now - x).max(0.0) / l_prev * 1e4
                }
            }
            _ => 0.0,
        };
        let Some(disloc) = est.disloc_bps(leader, side) else {
            armed = None;
            *skip_counts
                .entry(SkipReason::LowDislocation.as_str())
                .or_insert(0) += 1;
            continue;
        };
        let vol_lead = match leader {
            VenueId::Entropy => est.stats.vol_entropy_bps,
            VenueId::Hedge => est.stats.vol_hedge_bps,
        };
        let (ls, fs_s) = match leader {
            VenueId::Entropy => (r.entropy, r.hedge),
            VenueId::Hedge => (r.hedge, r.entropy),
        };
        let exec_latency_sec = est.exec_latency_sec(leader, cfg);
        let catchup_lag_sec = est.catchup_lag_sec(leader, cfg);
        let eff_beta = est.effective_beta(leader, cfg);
        let expected_remaining_move_bps = eff_beta * disloc;
        let min_required_move_bps =
            fs_s.spread_bps() + 2.0 * fee + cfg.latency_slip_buffer_bps + cfg.min_net_edge_bps;
        let ctx = EntryCtx {
            leader_delta_bps: leader_delta,
            vol_lead_bps: vol_lead,
            leader_retrace_bps: retrace,
            follower_delta_bps: follower_delta,
            disloc_bps: disloc,
            leader_spread_bps: ls.spread_bps(),
            follower_spread_bps: fs_s.spread_bps(),
            leader_fresh: true,
            follower_fresh: true,
            empirical_ok: !cfg.require_empirical_edge || est.direction_ok(cfg, leader),
            catchup_lag_sec,
            exec_latency_sec,
            expected_remaining_move_bps,
            min_required_move_bps,
        };
        let armed_since = armed.filter(|(_, s)| *s == side).map(|(t, _)| t);
        match signal::evaluate_entry(cfg, &ctx, r.ts, armed_since) {
            EntryOutcome::Skip(why) => {
                armed = None;
                *skip_counts.entry(why.as_str()).or_insert(0) += 1;
            }
            EntryOutcome::Arm => {
                if armed_since.is_none() {
                    armed = Some((r.ts, side));
                }
            }
            EntryOutcome::Go => {
                armed = None;
                go_signals += 1;
                let asks = [(fs_s.ask, fs_s.ask_sz)];
                let bids = [(fs_s.bid, fs_s.bid_sz)];
                let px_round = |px: f64, up: bool| pyfmt::px_round_grid(px, 4, up);
                let params = CostParams {
                    cfg,
                    side,
                    asks: &asks,
                    bids: &bids,
                    entry_fee_bps: fee,
                    exit_fee_bps: fee,
                    beta: est.stats.beta,
                    disloc_bps: disloc,
                    notional_cap: cfg.max_order_notional_usd,
                    size_step: 0.01,
                    min_base: 0.01,
                    min_notional: 10.0,
                    px_round: &px_round,
                };
                let (plan, why) = cost::plan_lead_lag(&params);
                if let Some(p) = plan {
                    planned_entries += 1;
                    if first_plan.is_none() {
                        first_plan = Some(p);
                    }
                } else {
                    *skip_counts.entry(why.as_str()).or_insert(0) += 1;
                }
            }
        }
    }

    if let Some(last) = rows.last() {
        est.refresh(cfg, last.ts);
        let prev = est.stats.leader;
        chosen_leader = est.choose_leader(cfg, prev);
    }

    ReplaySummary {
        rows_parsed: rows.len(),
        final_stats: est.stats,
        chosen_leader,
        go_signals,
        planned_entries,
        first_plan,
        avg_book_rt_cost_bps: if rt_cost_n > 0 {
            rt_cost_sum / rt_cost_n as f64
        } else {
            0.0
        },
        skip_counts,
    }
}

#[test]
fn offline_bbo_csv_replay_real_nvda_fixture() {
    const NVDA_CSV: &str = include_str!("fixtures/bbo_nvda_sample.csv");
    let cfg = LeadLagConf {
        enabled: true,
        leader_mode: "auto".into(),
        grid_ms: 1000,
        max_lag_sec: 3.0,
        stats_window_sec: 120.0,
        stats_refresh_sec: 5.0,
        min_grid_samples: 60,
        min_basis_samples: 30,
        impulse_window_sec: 2.0,
        require_empirical_edge: false,
        ..Default::default()
    };

    let summary = replay_bbo_csv(NVDA_CSV, &cfg, 0.9, 0.0);
    assert_eq!(summary.rows_parsed, 124, "all 124 real NVDA rows parsed");
    assert!(
        summary.final_stats.grid_samples >= 60,
        "grid_samples={}",
        summary.final_stats.grid_samples
    );
    assert!(
        summary.final_stats.basis_samples >= 30,
        "basis_samples={}",
        summary.final_stats.basis_samples
    );
    // Real xyz:NVDA vs Lighter NVDA structural premium is around -7.7 bps in this sample.
    assert!(
        summary.final_stats.basis_bps < -2.0 && summary.final_stats.basis_bps > -15.0,
        "unexpected NVDA structural basis: {} bps",
        summary.final_stats.basis_bps
    );
    assert!(
        summary.final_stats.vol_entropy_bps > 0.0 && summary.final_stats.vol_hedge_bps > 0.0,
        "real NVDA sample must have non-zero volatility"
    );
    assert!(
        summary.final_stats.llr_eh.is_finite()
            && summary.final_stats.llr_he.is_finite()
            && summary.final_stats.rho_peak_eh.is_finite()
            && summary.final_stats.rho_peak_he.is_finite()
    );
    assert!(
        summary.avg_book_rt_cost_bps > 0.0 && summary.avg_book_rt_cost_bps < 20.0,
        "avg RT cost {} bps",
        summary.avg_book_rt_cost_bps
    );
    assert!(
        !summary.skip_counts.is_empty(),
        "replay summary must track skip reasons"
    );
}

#[test]
fn offline_bbo_csv_replay_synthetic_detects_leader_and_plans_entry() {
    // Generate a 9-column CRLF CSV (exact recorder format):
    // - 300 ticks @ 250 ms with Entropy leading Hedge by 750 ms (lag = 3, > 630 ms default Tokyo
    //   exec_latency for Entropy->Hedge = 225ms leader prior + 100ms persist + 305ms hedge order)
    //   and -10 bps structural basis
    // - Followed by a +14 bps jump on Entropy while Hedge holds steady for 2 ticks (persistence + entry)
    let mut x: u64 = 42;
    let mut e_px = 99.90_f64;
    let mut rets = Vec::with_capacity(300);
    let mut e_series = Vec::with_capacity(300);
    for _ in 0..300 {
        x = x
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let u = 2.0 * ((x >> 33) as f64 / (1u64 << 31) as f64) - 1.0; // zero-mean [-1, 1)
        let r = u * 3.0; // +/-3 bps background
        rets.push(r);
        e_px *= 1.0 + r / 1e4;
        e_series.push(e_px);
    }
    let mut h_px = 100.0_f64;
    let mut h_series = Vec::with_capacity(300);
    for k in 0..300 {
        let r = if k >= 3 { rets[k - 3] } else { 0.0 };
        h_px *= 1.0 + r / 1e4;
        h_series.push(h_px);
    }

    let mut csv = String::from("ts,e_bid,e_bid_sz,e_ask,e_ask_sz,h_bid,h_bid_sz,h_ask,h_ask_sz\r\n");
    let t0 = 1_796_200_000.0;
    let mut push_row = |t: f64, e_mid: f64, h_mid: f64| {
        let eb = e_mid * 0.99995;
        let ea = e_mid * 1.00005;
        let hb = h_mid * 0.99995;
        let ha = h_mid * 1.00005;
        csv.push_str(&format!(
            "{t:.3},{eb:.5},50.0,{ea:.5},50.0,{hb:.5},50.0,{ha:.5},50.0\r\n"
        ));
    };
    for k in 0..300 {
        push_row(t0 + k as f64 * 0.25, e_series[k], h_series[k]);
    }
    // Clean +14 bps impulse on Entropy while Hedge lags for 2 ticks (arm at +0.25 s, Go at +0.50 s).
    let last_e = *e_series.last().unwrap();
    let last_h = *h_series.last().unwrap();
    push_row(t0 + 300.0 * 0.25, last_e * 1.0014, last_h);
    push_row(t0 + 301.0 * 0.25, last_e * 1.0014, last_h);

    let cfg = LeadLagConf {
        enabled: true,
        leader_mode: "auto".into(),
        grid_ms: 250,
        max_lag_sec: 2.0,
        stats_window_sec: 75.0,
        basis_window_sec: 120.0,
        stats_refresh_sec: 2.0,
        min_grid_samples: 120,
        min_basis_samples: 30,
        require_empirical_edge: false,
        impulse_window_sec: 1.0,
        min_impulse_bps: 5.0,
        min_impulse_zscore: 1.5,
        signal_persist_sec: 0.10,
        min_disloc_bps: 4.0,
        min_net_edge_bps: 2.0,
        latency_slip_buffer_bps: 1.0,
        ..Default::default()
    };

    let summary = replay_bbo_csv(&csv, &cfg, 0.9, 0.5);
    assert_eq!(summary.rows_parsed, 302);
    assert_eq!(
        summary.chosen_leader,
        Some(VenueId::Entropy),
        "auto mode must identify Entropy as leader; stats={:?}",
        summary.final_stats
    );
    assert!(
        summary.final_stats.llr_eh > 1.3 && summary.final_stats.rho_peak_eh > 0.7,
        "stats={:?}",
        summary.final_stats
    );
    assert!(
        (summary.final_stats.lag_eh_sec - 0.75).abs() < 0.3,
        "lag_eh_sec={}",
        summary.final_stats.lag_eh_sec
    );
    assert!(
        (summary.final_stats.basis_bps + 10.0).abs() < 1.5,
        "structural basis should be ~-10 bps, got {}",
        summary.final_stats.basis_bps
    );
    assert!(
        summary.go_signals >= 1,
        "expected >= 1 qualifying entry signal; skips={:?}",
        summary.skip_counts
    );
    assert!(
        summary.planned_entries >= 1,
        "expected >= 1 cost-approved entry plan; skips={:?}",
        summary.skip_counts
    );
    let plan = summary.first_plan.expect("first_plan");
    assert_eq!(plan.side, 1);
    assert!(plan.qty > 0.0);
    assert!(plan.cost.net_bps >= cfg.min_net_edge_bps);
    assert!(plan.cost.book_rt_cost_bps > 0.0);
}

#[test]
fn shadow_venue_feed_age_comp_walks_post_feed_age_book() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let dir = std::env::temp_dir().join(format!("m-ll-fcomp-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("mkdir");
    let cfg_path = dir.join("cfg.yaml");
    write_file(&cfg_path, SHADOW_LL_YAML);
    let cfg = config::load_config(&cfg_path, &EnvSource::None, "TKN", "lighter").expect("cfg");
    let phase = Arc::new(AtomicU8::new(0));
    let inner = ScriptedFakeVenue::make(VenueId::Entropy, &cfg.entropy, Arc::clone(&phase), 5.0);
    // Initial book at 100.00 / 100.01 with measured HL feed age = 225 ms.
    {
        let b = inner.book();
        let mut b = b.borrow_mut();
        b.apply_hl(
            &[RawLevel::new("100.00", "50")],
            &[RawLevel::new("100.01", "50")],
            0,
        )
        .unwrap();
        b.lag_sec = 0.225;
    }

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("rt");
    let local = tokio::task::LocalSet::new();
    local.block_on(&rt, async {
        // Without feed_age_comp: 50ms order latency fills BEFORE the book jumps at 150ms -> fills at 100.01.
        let v_no_comp = ShadowVenue::wrap(
            Rc::clone(&inner) as Rc<dyn Venue>,
            SimParams {
                latency_entropy_sec: 0.05,
                latency_hedge_sec: 0.0,
                feed_age_comp: false,
                virtual_equity_usd: None,
            },
        );
        let book_c = inner.book();
        let updater1 = tokio::task::spawn_local(async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            book_c
                .borrow_mut()
                .apply_hl(
                    &[RawLevel::new("100.50", "50")],
                    &[RawLevel::new("100.51", "50")],
                    0,
                )
                .unwrap();
        });
        let r1 = v_no_comp.send_taker(true, 1.0, 101.0, false).await.unwrap();
        updater1.await.unwrap();
        assert_eq!(r1.avg_px, Some(100.01));

        // Reset book to 100.00/100.01 with lag_sec = 0.225.
        {
            let b = inner.book();
            let mut b = b.borrow_mut();
            b.apply_hl(
                &[RawLevel::new("100.00", "50")],
                &[RawLevel::new("100.01", "50")],
                0,
            )
            .unwrap();
            b.lag_sec = 0.225;
        }
        // With feed_age_comp: 50ms + 225ms = 275ms latency walks the book AFTER the 120ms jump -> fills at 100.51!
        let v_comp = ShadowVenue::wrap(
            Rc::clone(&inner) as Rc<dyn Venue>,
            SimParams {
                latency_entropy_sec: 0.05,
                latency_hedge_sec: 0.0,
                feed_age_comp: true,
                virtual_equity_usd: None,
            },
        );
        let book_c2 = inner.book();
        let updater2 = tokio::task::spawn_local(async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            book_c2
                .borrow_mut()
                .apply_hl(
                    &[RawLevel::new("100.50", "50")],
                    &[RawLevel::new("100.51", "50")],
                    0,
                )
                .unwrap();
        });
        let r2 = v_comp.send_taker(true, 1.0, 101.0, false).await.unwrap();
        updater2.await.unwrap();
        assert_eq!(r2.avg_px, Some(100.51));
    });
    let _ = std::fs::remove_dir_all(&dir);
}

// ------------------------------------------------------------------------------------------------
// Milestone 2.4: Exchange-time alignment & latency-aware replay validation
// ------------------------------------------------------------------------------------------------

/// Replay timestamped `(venue, BookSample)` events in arrival (`recv_ts`) order through
/// `LeadLagEstimator` + `signal::evaluate_entry` + `cost::plan_lead_lag`.
fn replay_events_in_recv_order(
    mut events: Vec<(VenueId, BookSample)>,
    cfg: &LeadLagConf,
    entropy_fee_bps: f64,
    hedge_fee_bps: f64,
) -> ReplaySummary {
    events.sort_by(|a, b| a.1.recv_ts.total_cmp(&b.1.recv_ts));
    let mut est = LeadLagEstimator::new();
    est.set_fee_bps(entropy_fee_bps, hedge_fee_bps);
    let source = PriceSource::parse(&cfg.price_source);
    let mut armed: Option<(f64, i32)> = None;
    let mut chosen_leader: Option<VenueId> = None;
    let mut go_signals = 0usize;
    let mut planned_entries = 0usize;
    let mut first_plan: Option<LeadLagPlan> = None;
    let mut skip_counts: BTreeMap<&'static str, usize> = BTreeMap::new();

    for &(venue, sample) in &events {
        est.on_book(venue, sample, cfg);
        est.maybe_refresh(cfg, sample.recv_ts);
        let prev_leader = est.stats.leader;
        let leader = est.choose_leader(cfg, prev_leader);
        chosen_leader = leader;

        let Some(leader) = leader else {
            armed = None;
            *skip_counts.entry(SkipReason::NoLeader.as_str()).or_insert(0) += 1;
            continue;
        };
        let follower = leader.other();
        let fee = match follower {
            VenueId::Entropy => entropy_fee_bps,
            VenueId::Hedge => hedge_fee_bps,
        };
        let (Some(ls), Some(fs_s)) = (est.latest(leader), est.latest(follower)) else {
            continue;
        };
        let now_imp = ls.ts - cfg.impulse_window_sec;
        let (Some(l_prev), Some(f_prev)) = (
            est.price_at(leader, now_imp, source),
            est.price_at(follower, now_imp, source),
        ) else {
            armed = None;
            *skip_counts.entry(SkipReason::NoImpulse.as_str()).or_insert(0) += 1;
            continue;
        };
        let raw_delta = (ls.px(source) / l_prev - 1.0) * 1e4;
        if raw_delta == 0.0 {
            armed = None;
            *skip_counts.entry(SkipReason::NoImpulse.as_str()).or_insert(0) += 1;
            continue;
        }
        let side = if raw_delta > 0.0 { 1 } else { -1 };
        let leader_delta = raw_delta * side as f64;
        let follower_delta = (fs_s.px(source) / f_prev - 1.0) * 1e4 * side as f64;
        let extreme = est.extreme_in(leader, now_imp, ls.ts, source, side == 1);
        let retrace = match extreme {
            Some(x) => {
                if side == 1 {
                    (x - ls.px(source)).max(0.0) / l_prev * 1e4
                } else {
                    (ls.px(source) - x).max(0.0) / l_prev * 1e4
                }
            }
            None => 0.0,
        };
        let Some(disloc) = est.disloc_bps(leader, side) else {
            armed = None;
            *skip_counts.entry(SkipReason::LowDislocation.as_str()).or_insert(0) += 1;
            continue;
        };
        let vol_lead = match leader {
            VenueId::Entropy => est.stats.vol_entropy_bps,
            VenueId::Hedge => est.stats.vol_hedge_bps,
        };
        let exec_latency_sec = est.exec_latency_sec(leader, cfg);
        let catchup_lag_sec = est.catchup_lag_sec(leader, cfg);
        let eff_beta = est.effective_beta(leader, cfg);
        let expected_remaining_move_bps = eff_beta * disloc;
        let min_required_move_bps =
            fs_s.spread_bps() + 2.0 * fee + cfg.latency_slip_buffer_bps + cfg.min_net_edge_bps;
        let ctx = EntryCtx {
            leader_delta_bps: leader_delta,
            vol_lead_bps: vol_lead,
            leader_retrace_bps: retrace,
            follower_delta_bps: follower_delta,
            disloc_bps: disloc,
            leader_spread_bps: ls.spread_bps(),
            follower_spread_bps: fs_s.spread_bps(),
            leader_fresh: true,
            follower_fresh: true,
            empirical_ok: !cfg.require_empirical_edge || est.direction_ok(cfg, leader),
            catchup_lag_sec,
            exec_latency_sec,
            expected_remaining_move_bps,
            min_required_move_bps,
        };
        let armed_since = armed.filter(|(_, s)| *s == side).map(|(t, _)| t);
        match signal::evaluate_entry(cfg, &ctx, sample.recv_ts, armed_since) {
            EntryOutcome::Skip(why) => {
                armed = None;
                *skip_counts.entry(why.as_str()).or_insert(0) += 1;
            }
            EntryOutcome::Arm => {
                if armed_since.is_none() {
                    armed = Some((sample.recv_ts, side));
                }
            }
            EntryOutcome::Go => {
                armed = None;
                go_signals += 1;
                let asks = [(fs_s.ask, fs_s.ask_sz)];
                let bids = [(fs_s.bid, fs_s.bid_sz)];
                let px_round = |px: f64, up: bool| pyfmt::px_round_grid(px, 4, up);
                let params = CostParams {
                    cfg,
                    side,
                    asks: &asks,
                    bids: &bids,
                    entry_fee_bps: fee,
                    exit_fee_bps: fee,
                    beta: eff_beta,
                    disloc_bps: disloc,
                    notional_cap: cfg.max_order_notional_usd,
                    size_step: 0.01,
                    min_base: 0.01,
                    min_notional: 10.0,
                    px_round: &px_round,
                };
                let (plan, why) = cost::plan_lead_lag(&params);
                if let Some(p) = plan {
                    planned_entries += 1;
                    if first_plan.is_none() {
                        first_plan = Some(p);
                    }
                } else {
                    *skip_counts.entry(why.as_str()).or_insert(0) += 1;
                }
            }
        }
    }

    if let Some((_, last)) = events.last() {
        est.refresh(cfg, last.recv_ts);
        let prev = est.stats.leader;
        chosen_leader = est.choose_leader(cfg, prev);
    }

    ReplaySummary {
        rows_parsed: events.len(),
        final_stats: est.stats,
        chosen_leader,
        go_signals,
        planned_entries,
        first_plan,
        avg_book_rt_cost_bps: 0.0,
        skip_counts,
    }
}

fn make_random_walk_prices(n: usize, seed: u64, amp_bps: f64) -> (Vec<f64>, Vec<f64>) {
    let mut x = seed;
    let mut px = 100.0;
    let mut prices = Vec::with_capacity(n);
    let mut rets = Vec::with_capacity(n);
    for _ in 0..n {
        x = x
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let u = ((x >> 33) as f64 / (1u64 << 31) as f64) - 1.0;
        let r = u * amp_bps;
        rets.push(r);
        px *= 1.0 + r / 1e4;
        prices.push(px);
    }
    (prices, rets)
}

#[test]
fn replay_2_4a_pure_feed_delay_shift_creates_no_leader_and_no_entries() {
    let cfg = LeadLagConf {
        enabled: true,
        leader_mode: "auto".into(),
        grid_ms: 250,
        max_lag_sec: 3.0,
        stats_window_sec: 120.0,
        stats_refresh_sec: 5.0,
        min_grid_samples: 120,
        min_basis_samples: 30,
        impulse_window_sec: 1.0,
        signal_persist_sec: 0.0,
        min_impulse_bps: 5.0,
        min_disloc_bps: 4.0,
        require_empirical_edge: false,
        ..Default::default()
    };

    let (mut prices, _) = make_random_walk_prices(400, 12345, 7.0);
    // Append a sharp +20 bps jump at step 380 identically on BOTH venues at the exact same exchange time.
    let base = prices[379];
    for p in &mut prices[380..] {
        *p = base * 1.0020;
    }

    let t0 = 1_796_200_000.0;
    let mut events_ex = Vec::with_capacity(prices.len() * 2);
    let mut events_recv_only = Vec::with_capacity(prices.len() * 2);
    for (k, &px) in prices.iter().enumerate() {
        let ex_t = t0 + k as f64 * 0.25;
        let hs = 0.00005;
        // Lighter arrives 3ms late; HL arrives 225ms late, but both carry true exchange time `ex_t`.
        events_ex.push((
            VenueId::Hedge,
            BookSample::new(ex_t + 0.003, Some(ex_t), px * (1.0 - hs), 50.0, px * (1.0 + hs), 50.0),
        ));
        events_ex.push((
            VenueId::Entropy,
            BookSample::new(ex_t + 0.225, Some(ex_t), px * (1.0 - hs), 50.0, px * (1.0 + hs), 50.0),
        ));
        // Control: same arrival times WITHOUT exchange timestamps (legacy recv-time behaviour).
        events_recv_only.push((
            VenueId::Hedge,
            BookSample::new(ex_t + 0.003, None, px * (1.0 - hs), 50.0, px * (1.0 + hs), 50.0),
        ));
        events_recv_only.push((
            VenueId::Entropy,
            BookSample::new(ex_t + 0.225, None, px * (1.0 - hs), 50.0, px * (1.0 + hs), 50.0),
        ));
    }

    let aligned = replay_events_in_recv_order(events_ex, &cfg, 0.9, 0.0);
    assert_eq!(
        aligned.chosen_leader, None,
        "pure 225ms HL feed delay must NOT pick a leader under exchange-time alignment; stats={:?}",
        aligned.final_stats
    );
    assert_eq!(aligned.go_signals, 0, "no signals allowed on pure feed delay");
    assert_eq!(aligned.planned_entries, 0, "no entries allowed on pure feed delay");
    assert!((aligned.final_stats.feed_age_entropy_p50_ms - 225.0).abs() < 1.0);
    assert!((aligned.final_stats.feed_age_hedge_p50_ms - 3.0).abs() < 1.0);

    // Control verifies that without exchange-time alignment, the 225ms delay WOULD create a fake Hedge leader.
    let unaligned = replay_events_in_recv_order(events_recv_only, &cfg, 0.9, 0.0);
    assert_eq!(
        unaligned.chosen_leader,
        Some(VenueId::Hedge),
        "control: without ex_ts, 225ms HL feed delay creates a fake Hedge leader; stats={:?}",
        unaligned.final_stats
    );
}

#[test]
fn replay_2_4b_true_one_second_exchange_lag_still_trades() {
    let cfg = LeadLagConf {
        enabled: true,
        leader_mode: "auto".into(),
        grid_ms: 250,
        max_lag_sec: 3.0,
        stats_window_sec: 120.0,
        stats_refresh_sec: 5.0,
        min_grid_samples: 120,
        min_basis_samples: 30,
        impulse_window_sec: 1.0,
        signal_persist_sec: 0.0,
        min_impulse_bps: 5.0,
        min_impulse_zscore: 1.0,
        min_disloc_bps: 4.0,
        min_net_edge_bps: 2.0,
        entropy_order_latency_ms: 150.0,
        hedge_order_latency_ms: 305.0,
        require_empirical_edge: false,
        ..Default::default()
    };

    // Lighter leads HL by a TRUE 1.0 s (4 steps @ 250ms) in exchange time, plus 225ms HL feed delay.
    // Exchange-time exec_latency(Hedge) = 3ms + 0ms + 150ms = 153ms < 1000ms catch-up lag -> must trade!
    let (mut h_prices, rets) = make_random_walk_prices(360, 54321, 5.0);
    let mut e_prices = Vec::with_capacity(400);
    let mut px = 100.0;
    for k in 0..360 {
        let r = if k >= 4 { rets[k - 4] } else { 0.0 };
        px *= 1.0 + r / 1e4;
        e_prices.push(px);
    }
    // Append a clean +20 bps impulse on Lighter at step 360; HL follows 4 steps (1.0s) later.
    let h_last = *h_prices.last().unwrap();
    let e_last = *e_prices.last().unwrap();
    for step in 0..16 {
        h_prices.push(h_last * 1.0020);
        if step < 4 {
            e_prices.push(e_last);
        } else {
            e_prices.push(e_last * 1.0020);
        }
    }

    let t0 = 1_796_200_000.0;
    let hs = 0.00005;
    let mut events = Vec::with_capacity(h_prices.len() * 2);
    for k in 0..h_prices.len() {
        let ex_t = t0 + k as f64 * 0.25;
        let hp = h_prices[k];
        let ep = e_prices[k];
        events.push((
            VenueId::Hedge,
            BookSample::new(ex_t + 0.003, Some(ex_t), hp * (1.0 - hs), 50.0, hp * (1.0 + hs), 50.0),
        ));
        events.push((
            VenueId::Entropy,
            BookSample::new(ex_t + 0.225, Some(ex_t), ep * (1.0 - hs), 50.0, ep * (1.0 + hs), 50.0),
        ));
    }

    let summary = replay_events_in_recv_order(events, &cfg, 0.9, 0.0);
    assert_eq!(
        summary.chosen_leader,
        Some(VenueId::Hedge),
        "true 1s Lighter lead must be detected; stats={:?}",
        summary.final_stats
    );
    assert!(
        (summary.final_stats.lag_he_sec - 1.0).abs() < 0.3,
        "lag_he_sec={}",
        summary.final_stats.lag_he_sec
    );
    assert!(
        summary.planned_entries >= 1,
        "true 1s lag (> 375ms exec_latency) must produce >=1 planned entry; skips={:?}",
        summary.skip_counts
    );
}

#[test]
fn replay_2_4c_catchup_lag_below_exec_latency_skips_with_latency_too_high() {
    let cfg = LeadLagConf {
        enabled: true,
        leader_mode: "auto".into(),
        grid_ms: 250,
        max_lag_sec: 3.0,
        stats_window_sec: 120.0,
        stats_refresh_sec: 5.0,
        min_grid_samples: 120,
        min_basis_samples: 30,
        impulse_window_sec: 1.0,
        signal_persist_sec: 0.15,
        min_impulse_bps: 5.0,
        min_impulse_zscore: 1.0,
        min_disloc_bps: 4.0,
        min_net_edge_bps: 2.0,
        entropy_order_latency_ms: 150.0,
        hedge_order_latency_ms: 305.0,
        require_empirical_edge: false,
        ..Default::default()
    };

    // Lighter leads HL by only 250ms (1 grid step) in exchange time, while exchange-time
    // exec_latency(Hedge) = 3ms + 150ms (persist) + 150ms (HL order) = 303ms.
    // Because catch-up lag (250ms) <= exec_latency (303ms), every qualifying impulse must skip with LatencyTooHigh!
    let (mut h_prices, rets) = make_random_walk_prices(360, 99991, 5.0);
    let mut e_prices = Vec::with_capacity(380);
    let mut px = 100.0;
    for k in 0..360 {
        let r = if k >= 1 { rets[k - 1] } else { 0.0 };
        px *= 1.0 + r / 1e4;
        e_prices.push(px);
    }
    let h_last = *h_prices.last().unwrap();
    let e_last = *e_prices.last().unwrap();
    for step in 0..12 {
        h_prices.push(h_last * 1.0020);
        if step < 1 {
            e_prices.push(e_last);
        } else {
            e_prices.push(e_last * 1.0020);
        }
    }

    let t0 = 1_796_200_000.0;
    let hs = 0.00005;
    let mut events = Vec::with_capacity(h_prices.len() * 2);
    for k in 0..h_prices.len() {
        let ex_t = t0 + k as f64 * 0.25;
        let hp = h_prices[k];
        let ep = e_prices[k];
        events.push((
            VenueId::Hedge,
            BookSample::new(ex_t + 0.003, Some(ex_t), hp * (1.0 - hs), 50.0, hp * (1.0 + hs), 50.0),
        ));
        events.push((
            VenueId::Entropy,
            BookSample::new(ex_t + 0.225, Some(ex_t), ep * (1.0 - hs), 50.0, ep * (1.0 + hs), 50.0),
        ));
    }

    let summary = replay_events_in_recv_order(events, &cfg, 0.9, 0.0);
    assert_eq!(summary.chosen_leader, Some(VenueId::Hedge));
    assert!((summary.final_stats.lag_he_sec - 0.25).abs() < 0.05, "lag_he={}", summary.final_stats.lag_he_sec);
    assert_eq!(summary.planned_entries, 0, "must not trade when catch-up lag < exec_latency");
    assert!(
        summary.skip_counts.get(SkipReason::LatencyTooHigh.as_str()).copied().unwrap_or(0) >= 1,
        "expected latency_too_high skip; skips={:?}",
        summary.skip_counts
    );
}
