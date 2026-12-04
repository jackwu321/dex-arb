//! Deterministic engine integration test: lead-lag entry on the follower, take-profit exit, reduced
//! risk bookkeeping, no order ever sent to the leader, and the trade CSV/state files.

use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use async_trait::async_trait;
use entropy_arb_rs::book::{OrderBook, RawLevel, SharedBook};
use entropy_arb_rs::clock::{self, TestClock};
use entropy_arb_rs::config::{self, ConfVenueKind, Config, EnvSource, VenueConf};
use entropy_arb_rs::engine::{Engine, PathPlan, RunMode};
use entropy_arb_rs::lead_lag::state::{ActivePosition, EVENT_HEADER, TRADE_HEADER};
use entropy_arb_rs::shadow::simulate_ioc;
use entropy_arb_rs::sync::{Event, NamedTask};
use entropy_arb_rs::venue::{
    Leg, MarginSnap, NotifyFn, SendResult, TerminalInfo, Venue, VenueError, VenueId, VenueKind,
};
use std::sync::atomic::{AtomicUsize, Ordering};

static SEQ: AtomicUsize = AtomicUsize::new(0);

fn tmp_dir() -> PathBuf {
    let n = SEQ.fetch_add(1, Ordering::SeqCst);
    let d = std::env::temp_dir().join(format!("l_ll-{}-{}", std::process::id(), n));
    std::fs::create_dir_all(&d).expect("mkdir");
    d
}

const YAML: &str = "
lead_lag:
  enabled: true
  leader_mode: entropy
  price_source: mid
  require_empirical_edge: false
  min_impulse_zscore: 0
  signal_persist_sec: 0
  stats_refresh_sec: 1.0
  min_grid_samples: 1
  min_basis_samples: 1
  min_impulse_bps: 5.0
  min_disloc_bps: 4.0
  min_net_edge_bps: 2.0
  max_order_notional_usd: 100
  max_position_usd: 1000
entropy: {dex: io, taker_fee_bps: 0.0, max_position_usd: 1000}
hedge: {taker_fee_bps: 0.0, max_position_usd: 1000}
sizing: {max_order_notional_usd: 100, min_order_notional_usd: 10}
execution: {leverage: 3, staleness_sec: 10.0, no_open_windows_et: \"\", no_trade_windows_et: \"\"}
logging: {trades_csv: logs/trades.csv}
";

fn load_cfg(dir: &Path) -> Config {
    let p = dir.join("cfg.yaml");
    std::fs::write(&p, YAML).expect("write cfg");
    let mut cfg = config::load_config(&p, &EnvSource::None, "ABC", "lighter").expect("config");
    cfg.trades_csv = dir.join("logs/trades.csv").display().to_string();
    cfg
}

#[derive(Debug, Clone, Copy)]
struct Sent {
    is_buy: bool,
    qty: f64,
    limit: f64,
    reduce_only: bool,
}

struct FakeVenue {
    id: VenueId,
    kind: VenueKind,
    conf: VenueConf,
    book: SharedBook,
    size_decimals: u32,
    sends: RefCell<Vec<Sent>>,
    /// when set, `send_taker` returns this verbatim (unknown-outcome tests)
    send_override: RefCell<Option<SendResult>>,
    /// chain position reported by `fetch_position` (startup reconcile tests)
    chain_pos: RefCell<f64>,
    /// optional live taker fee returned by `fetch_live_taker_fee_bps`
    live_fee: RefCell<Result<Option<f64>, VenueError>>,
}

impl FakeVenue {
    fn new(id: VenueId, conf: &VenueConf, size_decimals: u32) -> Rc<FakeVenue> {
        let kind = match conf.kind {
            ConfVenueKind::Hl => VenueKind::Hl,
            _ => VenueKind::Lighter,
        };
        Rc::new(FakeVenue {
            id,
            kind,
            conf: conf.clone(),
            book: OrderBook::shared(),
            size_decimals,
            sends: RefCell::new(Vec::new()),
            send_override: RefCell::new(None),
            chain_pos: RefCell::new(0.0),
            live_fee: RefCell::new(Ok(None)),
        })
    }
    fn as_venue(self: &Rc<FakeVenue>) -> Rc<dyn Venue> {
        self.clone()
    }
}

#[async_trait(?Send)]
impl Venue for FakeVenue {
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
        0.01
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
    async fn fetch_live_taker_fee_bps(&self) -> Result<Option<f64>, VenueError> {
        self.live_fee.borrow().clone()
    }
    fn init_signer(&self) -> Result<(), VenueError> {
        Ok(())
    }
    async fn verify_identity(&self) -> Result<(), VenueError> {
        Ok(())
    }
    async fn set_leverage(&self, _lev: u32) -> Result<(), VenueError> {
        Ok(())
    }
    fn leverage_pending(&self) -> Option<u32> {
        None
    }
    fn start_tasks(&self, _stop: Rc<Event>, _notify: NotifyFn, _live: bool) -> Vec<NamedTask> {
        Vec::new()
    }
    fn ready_to_trade(&self) -> bool {
        true
    }
    fn px_round(&self, px: f64, up: bool) -> f64 {
        entropy_arb_rs::pyfmt::px_round_grid(px, 4, up)
    }
    async fn send_taker(
        &self,
        is_buy: bool,
        qty: f64,
        limit_px: f64,
        reduce_only: bool,
    ) -> Result<SendResult, VenueError> {
        self.sends.borrow_mut().push(Sent {
            is_buy,
            qty,
            limit: limit_px,
            reduce_only,
        });
        if let Some(r) = self.send_override.borrow().clone() {
            return Ok(r);
        }
        let r = {
            let b = self.book.borrow();
            simulate_ioc(
                &b,
                self.kind,
                is_buy,
                qty,
                limit_px,
                self.size_decimals,
                None,
            )
        };
        Ok(r)
    }
    async fn fetch_position(&self) -> Result<f64, VenueError> {
        Ok(*self.chain_pos.borrow())
    }
    async fn fetch_margin(&self) -> Result<Option<MarginSnap>, VenueError> {
        Ok(Some(MarginSnap {
            leg: Leg::flat(self.kind.as_str(), &self.conf.symbol, 0.05, 0.0),
            free: 10_000.0,
            equity: 10_000.0,
            ts: clock::now(),
        }))
    }
    async fn fetch_equity(&self) -> Result<Option<(f64, Option<f64>)>, VenueError> {
        Ok(Some((10_000.0, Some(10_000.0))))
    }
    async fn add_isolated_margin(&self, _usd: f64) -> Result<(), VenueError> {
        Ok(())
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

fn set_book(book: &SharedBook, bid: f64, ask: f64) {
    let mut b = book.borrow_mut();
    b.apply_lighter(
        Some(&[RawLevel::new(&format!("{bid:.6}"), "1000.0")]),
        Some(&[RawLevel::new(&format!("{ask:.6}"), "1000.0")]),
        true,
    )
    .expect("apply");
}

#[test]
fn lead_lag_entry_take_profit_round_trip() {
    let dir = tmp_dir();
    let cfg = load_cfg(&dir);
    let paths =
        PathPlan::for_mode(RunMode::Live, &cfg, Path::new("."), &dir.join("logs")).expect("paths");
    let tc = TestClock::new(1_000_060.5);
    clock::set_clock(tc.clone());

    let e = FakeVenue::new(VenueId::Entropy, &cfg.entropy, 1);
    let h = FakeVenue::new(VenueId::Hedge, &cfg.hedge, 2);
    let eng = Engine::new(
        cfg,
        RunMode::Live,
        paths.clone(),
        e.as_venue(),
        h.as_venue(),
    )
    .expect("engine");
    eng.set_pair_constants();

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("rt");
    let local = tokio::task::LocalSet::new();
    let mut daily_pnl = 0.0;
    local.block_on(&rt, async {
        // 60 s of quiet history at 100.00 on both venues -> structural basis 0.
        set_book(&e.book, 99.995, 100.005);
        set_book(&h.book, 99.995, 100.005);
        for k in 0..=60 {
            let t = 1_000_000.0 + k as f64;
            tc.set_wall(t);
            eng.ll_on_book_update(VenueId::Entropy, t);
            eng.ll_on_book_update(VenueId::Hedge, t);
        }
        tc.set_wall(1_000_060.5);
        // Leader jumps +10 bps; the follower has not moved yet.
        set_book(&e.book, 100.095, 100.105);
        set_book(&h.book, 99.995, 100.005);
        eng.ll_on_book_update(VenueId::Entropy, 1_000_060.5);
        eng.ll_on_book_update(VenueId::Hedge, 1_000_060.5);

        // signal_persist_sec = 0: a single qualifying evaluation enters immediately.
        eng.ll_evaluate().await.expect("entry");
        let pos = eng.ll.borrow().pos.clone();
        let pos = pos.expect("entry must open a follower position");
        assert_eq!(pos.follower, VenueId::Hedge);
        assert_eq!(pos.side, 1);
        assert!(pos.qty > 0.0);
        // Only the follower was traded; the leader venue never sees an order.
        assert_eq!(e.sends.borrow().len(), 0, "leader must never be traded");
        assert_eq!(h.sends.borrow().len(), 1, "one follower entry");
        assert!(!h.sends.borrow()[0].reduce_only, "entry is not reduce-only");
        assert!(
            h.sends.borrow()[0].is_buy
                && h.sends.borrow()[0].qty > 0.0
                && h.sends.borrow()[0].limit >= 100.005
        );

        // Follower catches up: +5 bps is above the dynamic take-profit target (0.75 * 6.5 = 4.875).
        tc.set_wall(1_000_061.2);
        set_book(&h.book, 100.055, 100.065);
        eng.ll_on_book_update(VenueId::Hedge, 1_000_061.2);
        eng.ll_evaluate().await.expect("exit");
        assert!(
            eng.ll.borrow().pos.is_none(),
            "take-profit must flatten the position"
        );
        assert_eq!(h.sends.borrow().len(), 2, "one follower entry + one close");
        assert!(
            h.sends.borrow()[1].reduce_only,
            "the close must be reduce-only"
        );
        assert!(!h.sends.borrow()[1].is_buy && h.sends.borrow()[1].limit <= 100.055);
        assert!((eng.st.borrow().v[VenueId::Hedge.idx()].position).abs() < 1e-9);
        assert_eq!(eng.ll.borrow().trades, 1);
        assert!(eng.ll.borrow().daily_realized_pnl > 0.0);
        daily_pnl = eng.ll.borrow().daily_realized_pnl;
    });
    clock::reset_clock();

    let csv = std::fs::read_to_string(&paths.ll_trades_csv).expect("trade CSV");
    let mut lines = csv.lines();
    assert_eq!(lines.next(), Some(TRADE_HEADER));
    let row = lines.next().expect("one trade row");
    assert!(row.contains("take_profit"), "{row}");
    // The daily PnL must equal the single CSV row's net exactly (no double booking).
    let cols: Vec<&str> = row.split(',').collect();
    let csv_net: f64 = cols[19].parse().expect("net_pnl_usd");
    assert!(
        (csv_net - daily_pnl).abs() < 1e-6,
        "csv net {csv_net} vs daily {daily_pnl}"
    );
    let state = std::fs::read_to_string(&paths.ll_state_json).expect("state file");
    assert_eq!(state.trim(), "null");
    let _ = std::fs::remove_dir_all(&dir);
}

// ------------------------------------------------------------------------------------------------
// regression helpers / cases
// ------------------------------------------------------------------------------------------------

fn make_engine(
    dir: &Path,
    cfg: Config,
    mode: RunMode,
) -> (Rc<Engine>, Rc<FakeVenue>, Rc<FakeVenue>, PathPlan) {
    let _ = std::fs::create_dir_all(dir.join("logs"));
    let paths = PathPlan::for_mode(mode, &cfg, Path::new("."), &dir.join("logs")).expect("paths");
    let e = FakeVenue::new(VenueId::Entropy, &cfg.entropy, 1);
    let h = FakeVenue::new(VenueId::Hedge, &cfg.hedge, 2);
    let eng = Engine::new(cfg, mode, paths.clone(), e.as_venue(), h.as_venue()).expect("engine");
    eng.set_pair_constants();
    (eng, e, h, paths)
}

fn injected_pos(entry_px: f64, qty: f64, entry_ts: f64, entry_fee_bps: f64) -> ActivePosition {
    ActivePosition {
        id: 7,
        follower: VenueId::Hedge,
        leader: VenueId::Entropy,
        side: 1,
        qty,
        entry_px,
        entry_ts,
        entry_fee_bps,
        leader_entry_mid: entry_px,
        leader_peak_mid: entry_px,
        basis_at_entry_bps: 0.0,
        expected_move_bps: 10.0,
        peak_mark_net_bps: 0.0,
        exit_attempts: 0,
        last_exit_attempt_ts: 0.0,
        tau_at_entry_sec: 10.0,
        realized_net_usd: 0.0,
        realized_fee_usd: 0.0,
        entry_leader_move_bps: 10.0,
        entry_disloc_bps: 6.0,
        entry_beta: 0.65,
        entry_exp_net_bps: 5.0,
        entry_book_rt_cost_bps: 2.0,
    }
}

#[test]
fn round_trip_books_pnl_and_fees_exactly_once() {
    let dir = tmp_dir();
    let mut cfg = load_cfg(&dir);
    cfg.hedge.fee_bps = 2.0;
    let (eng, e, h, paths) = make_engine(&dir, cfg, RunMode::Live);
    let tc = TestClock::new(1_000_100.0);
    clock::set_clock(tc.clone());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("rt");
    let local = tokio::task::LocalSet::new();
    local.block_on(&rt, async {
        set_book(&e.book, 100.0, 100.02);
        set_book(&h.book, 101.0, 101.02);
        eng.ll.borrow_mut().pos = Some(injected_pos(100.0, 1.0, 1_000_090.0, 2.0));
        eng.ll.borrow_mut().force_flatten = true;
        eng.ll_evaluate().await.expect("exit");
        let ll = eng.ll.borrow();
        assert!(ll.pos.is_none(), "must fully flatten");
        assert_eq!(ll.trades, 1);
        // gross +1.0000; fees (100*2 + 101*2) * 1 / 1e4 = 0.0402; net 0.9598.
        assert!((ll.fees_usd - 0.0402).abs() < 1e-9, "fees {}", ll.fees_usd);
        assert!(
            (ll.daily_realized_pnl - 0.9598).abs() < 1e-9,
            "daily {}",
            ll.daily_realized_pnl
        );
    });
    clock::reset_clock();

    let csv = std::fs::read_to_string(&paths.ll_trades_csv).expect("trade csv");
    let row = csv.lines().nth(1).expect("row");
    let cols: Vec<&str> = row.split(',').collect();
    let f = |i: usize| cols[i].parse::<f64>().expect("number");
    assert!((f(10) - 10.0).abs() < 1e-9, "leader_move_bps {}", cols[10]);
    assert!((f(11) - 6.0).abs() < 1e-9, "disloc_at_entry_bps {}", cols[11]);
    assert!((f(12) - 0.65).abs() < 1e-9, "est_beta {}", cols[12]);
    assert!((f(13) - 5.0).abs() < 1e-9, "exp_net_bps {}", cols[13]);
    assert!((f(14) - 2.0).abs() < 1e-9, "book_rt_cost_bps {}", cols[14]);
    assert!((f(18) - 0.0402).abs() < 1e-9, "fee_usd {}", cols[18]);
    assert!((f(19) - 0.9598).abs() < 1e-9, "net_pnl_usd {}", cols[19]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn unresolved_entry_is_registered_and_blocks_the_next_tick() {
    let dir = tmp_dir();
    let cfg = load_cfg(&dir);
    let (eng, e, h, _paths) = make_engine(&dir, cfg, RunMode::Live);
    let tc = TestClock::new(1_000_060.5);
    clock::set_clock(tc.clone());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("rt");
    let local = tokio::task::LocalSet::new();
    local.block_on(&rt, async {
        set_book(&e.book, 99.995, 100.005);
        set_book(&h.book, 99.995, 100.005);
        for k in 0..=60 {
            let t = 1_000_000.0 + k as f64;
            tc.set_wall(t);
            eng.ll_on_book_update(VenueId::Entropy, t);
            eng.ll_on_book_update(VenueId::Hedge, t);
        }
        tc.set_wall(1_000_060.5);
        set_book(&e.book, 100.095, 100.105);
        set_book(&h.book, 99.995, 100.005);
        eng.ll_on_book_update(VenueId::Entropy, 1_000_060.5);
        eng.ll_on_book_update(VenueId::Hedge, 1_000_060.5);
        *h.send_override.borrow_mut() = Some(SendResult {
            status: "sent-unconfirmed".into(),
            filled_base: 0.0,
            avg_px: None,
            err: None,
            unresolved: true,
            coi: None,
        });

        eng.ll_evaluate().await.expect("entry attempt");
        assert!(
            eng.st.borrow().unresolved_ts[VenueId::Hedge.idx()].is_some(),
            "unknown outcome must be registered"
        );
        assert!(eng.reconcile_evt.is_set(), "reconcile must be requested");
        assert!(eng.ll.borrow().pos.is_none());
        assert_eq!(h.sends.borrow().len(), 1);

        // Blocked by the unresolved gate: no second order.
        eng.ll_evaluate().await.expect("blocked tick");
        assert_eq!(h.sends.borrow().len(), 1, "must not retry while unresolved");
    });
    clock::reset_clock();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn failed_exit_retries_are_throttled_to_exit_retry_sec() {
    let dir = tmp_dir();
    let mut cfg = load_cfg(&dir);
    cfg.lead_lag.exit_retry_sec = 0.5;
    let (eng, e, h, _paths) = make_engine(&dir, cfg, RunMode::Live);
    let tc = TestClock::new(1_000_100.0);
    clock::set_clock(tc.clone());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("rt");
    let local = tokio::task::LocalSet::new();
    local.block_on(&rt, async {
        set_book(&e.book, 99.9, 100.1);
        set_book(&h.book, 99.9, 100.1);
        *h.send_override.borrow_mut() = Some(SendResult {
            status: "rejected".into(),
            filled_base: 0.0,
            avg_px: None,
            err: None,
            unresolved: false,
            coi: None,
        });
        eng.ll.borrow_mut().pos = Some(injected_pos(100.0, 1.0, 1_000_090.0, 0.0));
        eng.ll.borrow_mut().force_flatten = true;

        eng.ll_evaluate().await.expect("first exit attempt");
        assert_eq!(h.sends.borrow().len(), 1, "the first attempt is never throttled");
        assert_eq!(
            eng.ll.borrow().pos.as_ref().expect("still open").exit_attempts,
            1
        );

        // Hot book frames inside the retry window must not send (or escalate exit_attempts) again.
        tc.set_wall(1_000_100.2);
        eng.ll_evaluate().await.expect("throttled frame");
        assert_eq!(
            h.sends.borrow().len(),
            1,
            "a hot book must not retry inside exit_retry_sec"
        );
        assert_eq!(
            eng.ll.borrow().pos.as_ref().expect("still open").exit_attempts,
            1
        );

        // Once the retry window elapses the next attempt goes out.
        tc.set_wall(1_000_100.6);
        eng.ll_evaluate().await.expect("retry after the window");
        assert_eq!(
            h.sends.borrow().len(),
            2,
            "retries must resume at the exit_retry_sec cadence"
        );
    });
    clock::reset_clock();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn reconcile_uses_the_local_position_or_fixed_leader_and_halts_unknown_auto() {
    let dir = tmp_dir();
    let mut cfg = load_cfg(&dir);
    cfg.lead_lag.leader_mode = "entropy".into();
    let (eng, _e, _h, _paths) = make_engine(&dir, cfg, RunMode::Live);
    let tc = TestClock::new(1_000_100.0);
    clock::set_clock(tc.clone());
    let _rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("rt");

    // No estimator leader yet (startup), fixed mode: adopt the orphan on the follower.
    eng.ll_on_reconcile(VenueId::Hedge, 1.5);
    {
        let ll = eng.ll.borrow();
        let pos = ll.pos.as_ref().expect("orphan adopted");
        assert_eq!(pos.leader, VenueId::Entropy);
        assert_eq!(pos.follower, VenueId::Hedge);
        assert_eq!(pos.side, 1);
        assert!((pos.qty - 1.5).abs() < 1e-12);
        assert!(ll.force_flatten);
    }

    // Auto with no decided leader cannot attribute the chain position: halt.
    eng.ll.borrow_mut().pos = None;
    eng.ll.borrow_mut().halted = false;
    eng.cfg.borrow_mut().lead_lag.leader_mode = "auto".into();
    eng.ll_on_reconcile(VenueId::Hedge, 2.0);
    assert!(eng.ll.borrow().halted, "unknown Auto leader must halt");
    assert!(eng.ll.borrow().pos.is_none());
    clock::reset_clock();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn shutdown_flatten_closes_the_position_with_reduce_only() {
    let dir = tmp_dir();
    let cfg = load_cfg(&dir);
    let (eng, e, h, _paths) = make_engine(&dir, cfg, RunMode::Live);
    let tc = TestClock::new(1_000_100.0);
    clock::set_clock(tc.clone());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("rt");
    let local = tokio::task::LocalSet::new();
    local.block_on(&rt, async {
        set_book(&e.book, 99.9, 100.1);
        set_book(&h.book, 99.9, 100.1);
        eng.ll.borrow_mut().pos = Some(injected_pos(100.0, 1.0, 1_000_090.0, 0.0));
        eng.ll_shutdown_flatten().await;
        assert!(eng.ll.borrow().pos.is_none(), "shutdown must flatten");
        let sends = h.sends.borrow();
        let last = sends.last().expect("a close order");
        assert!(last.reduce_only, "close must be reduce-only");
        assert!(!last.is_buy);
    });
    clock::reset_clock();
    let _ = std::fs::remove_dir_all(&dir);
}

fn seed_quiet_estimator(
    eng: &Rc<Engine>,
    e: &Rc<FakeVenue>,
    h: &Rc<FakeVenue>,
    now: f64,
) {
    set_book(&e.book, 99.995, 100.005);
    set_book(&h.book, 99.995, 100.005);
    eng.ll_on_book_update(VenueId::Entropy, now);
    eng.ll_on_book_update(VenueId::Hedge, now);
    eng.ll.borrow_mut().estimator.seed_basis(-10.0, now);
}

#[test]
fn quiet_book_still_schedules_the_next_exit_check() {
    let dir = tmp_dir();
    let mut cfg = load_cfg(&dir);
    cfg.lead_lag.leader_stale_exit_sec = 1_000.0;
    cfg.staleness_sec = 1_000.0;
    let (eng, e, h, _paths) = make_engine(&dir, cfg, RunMode::Live);
    let tc = TestClock::new(1_000_100.0);
    clock::set_clock(tc.clone());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("rt");
    let local = tokio::task::LocalSet::new();
    local.block_on(&rt, async {
        seed_quiet_estimator(&eng, &e, &h, 1_000_100.0);
        eng.ll.borrow_mut().pos = Some(injected_pos(100.0, 1.0, 1_000_099.0, 0.0));
        eng.st.borrow_mut().poke_due = None;
        eng.ll_evaluate().await.expect("passive exit evaluation");
        assert!(eng.ll.borrow().pos.is_some(), "no exit yet");
        assert!(
            eng.st.borrow().poke_due.is_some(),
            "a quiet book must still schedule a wake-up"
        );
    });
    clock::reset_clock();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn timeout_exit_fires_without_a_new_book_update() {
    let dir = tmp_dir();
    let mut cfg = load_cfg(&dir);
    cfg.lead_lag.leader_stale_exit_sec = 1_000.0;
    cfg.staleness_sec = 1_000.0;
    let (eng, e, h, paths) = make_engine(&dir, cfg, RunMode::Live);
    let tc = TestClock::new(1_000_100.0);
    clock::set_clock(tc.clone());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("rt");
    let local = tokio::task::LocalSet::new();
    local.block_on(&rt, async {
        seed_quiet_estimator(&eng, &e, &h, 1_000_100.0);
        // 20 s held (> max_hold_sec = 10) with no further book frames.
        eng.ll.borrow_mut().pos = Some(injected_pos(100.0, 1.0, 1_000_080.0, 0.0));
        eng.ll_evaluate().await.expect("timeout exit");
        assert!(eng.ll.borrow().pos.is_none(), "timeout must flatten");
        assert!(h.sends.borrow().last().is_some_and(|s| s.reduce_only));
    });
    clock::reset_clock();
    let csv = std::fs::read_to_string(&paths.ll_trades_csv).expect("trade csv");
    assert!(csv.contains("timeout_exit"), "{csv}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn shadow_startup_does_not_import_the_live_chain_position() {
    let dir = tmp_dir();
    let cfg = load_cfg(&dir);
    let (eng, e, h, _paths) = make_engine(&dir, cfg, RunMode::Shadow);
    *e.chain_pos.borrow_mut() = 1.0;
    *h.chain_pos.borrow_mut() = 3.0;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("rt");
    let local = tokio::task::LocalSet::new();
    local.block_on(&rt, async {
        // STRICT startup reconcile (this is the pass that used to bypass the shadow guard).
        eng.reconcile_positions(false, true).await.expect("reconcile");
        let st = eng.st.borrow();
        assert_eq!(st.v[VenueId::Entropy.idx()].position, 0.0);
        assert_eq!(st.v[VenueId::Hedge.idx()].position, 0.0);
    });
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn fee_guard_blocks_lead_lag_entry_but_allows_exit_and_ignores_lookup_error() {
    let dir = tmp_dir();
    let mut cfg = load_cfg(&dir);
    cfg.entropy.hl_dex = "xyz".to_string();
    cfg.entropy.fee_bps = 0.9;
    cfg.lead_lag.leader_stale_exit_sec = 1_000.0;
    cfg.staleness_sec = 1_000.0;
    let (eng, e, h, _paths) = make_engine(&dir, cfg.clone(), RunMode::Live);
    *e.live_fee.borrow_mut() = Ok(Some(9.0));

    let tc = TestClock::new(1_000_000.0);
    clock::set_clock(tc.clone());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("rt");
    let local = tokio::task::LocalSet::new();
    local.block_on(&rt, async {
        eng.check_startup_fee_guard().await;
        assert!(eng.st.borrow().fee_guard_block_opens);

        // Seed 5s of quiet history at 100.00 (basis = 0), then apply a +10 bps leader impulse.
        set_book(&e.book, 99.995, 100.005);
        set_book(&h.book, 99.995, 100.005);
        for k in 0..=5 {
            let t = 1_000_000.0 + k as f64;
            tc.set_wall(t);
            eng.ll_on_book_update(VenueId::Entropy, t);
            eng.ll_on_book_update(VenueId::Hedge, t);
        }
        tc.set_wall(1_000_005.5);
        set_book(&e.book, 100.095, 100.105);
        set_book(&h.book, 99.995, 100.005);
        eng.ll_on_book_update(VenueId::Entropy, 1_000_005.5);
        eng.ll_on_book_update(VenueId::Hedge, 1_000_005.5);

        eng.ll_evaluate().await.expect("blocked entry");
        assert!(eng.ll.borrow().pos.is_none(), "fee guard must block new lead-lag entry");
        assert!(h.sends.borrow().is_empty(), "no entry order may be sent under fee guard");

        // An existing open position MUST still be allowed to exit under fee guard!
        eng.ll.borrow_mut().pos = Some(injected_pos(100.0, 1.0, 999_980.0, 0.0));
        eng.ll_evaluate().await.expect("exit allowed under fee guard");
        assert!(eng.ll.borrow().pos.is_none(), "open position must still exit under fee guard");
        assert!(h.sends.borrow().last().is_some_and(|s| s.reduce_only));
    });

    // Lookup error warns only and does NOT block new entries
    let dir2 = tmp_dir();
    let (eng2, e2, h2, _paths2) = make_engine(&dir2, cfg, RunMode::Live);
    *e2.live_fee.borrow_mut() = Err(VenueError::timeout());
    local.block_on(&rt, async {
        eng2.check_startup_fee_guard().await;
        assert!(!eng2.st.borrow().fee_guard_block_opens);
        set_book(&e2.book, 99.995, 100.005);
        set_book(&h2.book, 99.995, 100.005);
        for k in 0..=5 {
            let t = 1_000_000.0 + k as f64;
            tc.set_wall(t);
            eng2.ll_on_book_update(VenueId::Entropy, t);
            eng2.ll_on_book_update(VenueId::Hedge, t);
        }
        tc.set_wall(1_000_005.5);
        set_book(&e2.book, 100.095, 100.105);
        set_book(&h2.book, 99.995, 100.005);
        eng2.ll_on_book_update(VenueId::Entropy, 1_000_005.5);
        eng2.ll_on_book_update(VenueId::Hedge, 1_000_005.5);
        eng2.ll_evaluate().await.expect("entry allowed after lookup error");
        assert!(eng2.ll.borrow().pos.is_some(), "lookup error must not block lead-lag entry");
    });

    clock::reset_clock();
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&dir2);
}

#[test]
fn engine_writes_ll_events_csv_under_log_dir_on_settled_probe() {
    let dir = tmp_dir();
    let mut cfg = load_cfg(&dir);
    cfg.lead_lag.empirical_horizon_sec = 2.0;
    cfg.lead_lag.min_grid_samples = 10;
    cfg.lead_lag.min_basis_samples = 5;
    cfg.lead_lag.grid_ms = 250;
    let (eng, e, h, paths) = make_engine(&dir, cfg, RunMode::Shadow);
    assert!(
        paths.ll_events_csv.starts_with(dir.join("logs")),
        "shadow ll_events_csv must be under --log-dir: {}",
        paths.ll_events_csv.display()
    );
    let tc = TestClock::new(1_000_000.0);
    clock::set_clock(tc.clone());
    let t0 = 1_000_000.0;
    // Warm up estimator via ll_on_book_stamp.
    set_book(&e.book, 99.995, 100.005);
    set_book(&h.book, 99.995, 100.005);
    for k in 0..40 {
        let t = t0 + k as f64 * 0.25;
        tc.set_wall(t);
        let ex_ms = (t * 1000.0) as i64;
        eng.ll_on_book_stamp(VenueId::Entropy, t, Some(ex_ms));
        eng.ll_on_book_stamp(VenueId::Hedge, t, Some(ex_ms));
    }
    eng.ll.borrow_mut().estimator.stats.leader = Some(VenueId::Entropy);
    // Leader (Entropy) jumps +10 bps; follower (Hedge) stays at 100.00 then catches up.
    let t_imp = t0 + 11.0;
    set_book(&e.book, 100.095, 100.105);
    eng.ll_on_book_stamp(VenueId::Entropy, t_imp, Some((t_imp * 1000.0) as i64));
    eng.ll_on_book_stamp(VenueId::Hedge, t_imp, Some((t_imp * 1000.0) as i64));
    for step in 1..=8 {
        let t = t_imp + step as f64 * 0.25;
        if step == 3 {
            set_book(&h.book, 100.095, 100.105);
        }
        eng.ll_on_book_stamp(VenueId::Entropy, t, Some((t * 1000.0) as i64));
        eng.ll_on_book_stamp(VenueId::Hedge, t, Some((t * 1000.0) as i64));
    }
    clock::reset_clock();

    let csv = std::fs::read_to_string(&paths.ll_events_csv).expect("ll-events csv written");
    let lines: Vec<&str> = csv.lines().collect();
    assert_eq!(lines.len(), 2, "expected header + 1 settled probe row:\n{csv}");
    assert_eq!(lines[0], EVENT_HEADER);
    assert_eq!(lines[1].split(',').count(), 14, "row: {}", lines[1]);
    let _ = std::fs::remove_dir_all(&dir);
}
