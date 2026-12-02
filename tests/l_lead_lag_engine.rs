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
use entropy_arb_rs::lead_lag::state::TRADE_HEADER;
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
        Ok(0.0)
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

        // First call arms the persistence timer (persist = 0), second enters.
        eng.ll_evaluate().await.expect("arm");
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
    });
    clock::reset_clock();

    let csv = std::fs::read_to_string(&paths.ll_trades_csv).expect("trade CSV");
    let mut lines = csv.lines();
    assert_eq!(lines.next(), Some(TRADE_HEADER));
    let row = lines.next().expect("one trade row");
    assert!(row.contains("take_profit"), "{row}");
    let state = std::fs::read_to_string(&paths.ll_state_json).expect("state file");
    assert_eq!(state.trim(), "null");
    let _ = std::fs::remove_dir_all(&dir);
}
