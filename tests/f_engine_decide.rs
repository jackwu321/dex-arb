//! [F] Parity tests for: engine startup/scan/thresholds/lots/midline/caps.
//! Port of the tests listed for owner F in DESIGN.md §10 (tests.md §2.6.1-§2.6.6, test_hard_limits.py :63,
//! critic new test 4). Expected values are the Python reference values quoted in tests.md.
//!
//! The engine test doubles live in this file (tests.md §1.2 `StubVenue`; `make_cfg`/`make_engine` of
//! §1.1 with the config.py defaults, NOT the TKN config). Every test runs inside a paused current-thread
//! runtime + LocalSet with a `TestClock` (wall 1.8e9 + tokio's paused time), because `_scan` spawns poke
//! timers.

mod support;

use async_trait::async_trait;
use entropy_arb_rs::book::{plan_arb, ArbPlan, OrderBook, PlanParams, RawLevel, SharedBook};
use entropy_arb_rs::clock::{self, TestClock};
use entropy_arb_rs::config::{ConfVenueKind, Config, FeeGuardMode, RiskConf, SingleLegConf, VenueConf};
use entropy_arb_rs::engine::lots::{lots_json, parse_lots_json};
use entropy_arb_rs::engine::scan::{in_no_open_window, is_margin_reject, parse_windows};
use entropy_arb_rs::engine::{Direction, Engine, Lot, LotH, PathPlan, PendingRead, RunMode};
use entropy_arb_rs::logfmt;
use entropy_arb_rs::pyfmt::{fmt_f, repr_f64};
use entropy_arb_rs::sync::{Event, NamedTask};
use entropy_arb_rs::venue::{Leg, MarginSnap, NotifyFn, SendResult, TerminalInfo, Venue, VenueError, VenueId, VenueKind};
use std::cell::{Cell, RefCell};
use std::future::Future;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};

const E: VenueId = VenueId::Entropy;
const H: VenueId = VenueId::Hedge;
const T0: f64 = 1_800_000_000.0;

// =============================================================================================
// Harness
// =============================================================================================

thread_local! {
    static TCLOCK: RefCell<Option<Rc<TestClock>>> = const { RefCell::new(None) };
}

/// Run `f` inside a paused current-thread runtime + LocalSet with a TestClock at wall `T0`.
fn run<F, Fut>(f: F) -> Fut::Output
where
    F: FnOnce() -> Fut,
    Fut: Future,
{
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().expect("runtime");
    let local = tokio::task::LocalSet::new();
    local.block_on(&rt, async move {
        let c = TestClock::new(T0);
        clock::set_clock(c.clone());
        TCLOCK.with(|t| *t.borrow_mut() = Some(c));
        logfmt::capture_start();
        f().await
    })
}

fn set_wall(t: f64) {
    TCLOCK.with(|c| c.borrow().as_ref().expect("clock").set_wall(t));
}

fn now() -> f64 {
    clock::now()
}

fn tmpdir() -> PathBuf {
    static N: AtomicUsize = AtomicUsize::new(0);
    let d = std::env::temp_dir().join(format!("f_engine_decide_{}_{}", std::process::id(), N.fetch_add(1, Ordering::SeqCst)));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).expect("tmpdir");
    d
}

fn approx(a: f64, b: f64, tol: f64) {
    assert!((a - b).abs() <= tol, "{a} != {b} (tol {tol})");
}

fn msgs() -> Vec<String> {
    logfmt::capture_take_msgs()
}

fn has(m: &[String], s: &str) -> bool {
    m.iter().any(|x| x == s)
}

// ---------------------------------------------------------------------------------------------
// StubVenue (test_engine.py:40-55)
// ---------------------------------------------------------------------------------------------

struct Stub {
    id: VenueId,
    name: String,
    kind: VenueKind,
    book: SharedBook,
    fee: Cell<f64>,
    cap: f64,
    entry: RefCell<Result<Option<f64>, VenueError>>,
    live_fee: RefCell<Result<Option<f64>, VenueError>>,
}

impl Stub {
    fn new(id: VenueId, name: &str) -> Rc<Stub> {
        Rc::new(Stub {
            id,
            name: name.to_string(),
            kind: if id == E { VenueKind::Hl } else { VenueKind::Lighter },
            book: OrderBook::shared(),
            fee: Cell::new(0.0),
            cap: 10000.0,
            // StubVenue has no `kind`: `_entry_px` raises AttributeError (caught, WARNING)
            entry: RefCell::new(Err(VenueError::new("AttributeError", "'StubVenue' object has no attribute 'kind'"))),
            live_fee: RefCell::new(Ok(None)),
        })
    }
}

#[async_trait(?Send)]
impl Venue for Stub {
    fn id(&self) -> VenueId {
        self.id
    }
    fn name(&self) -> &str {
        &self.name
    }
    fn kind(&self) -> VenueKind {
        self.kind
    }
    fn symbol(&self) -> &str {
        "ABC"
    }
    fn fee_bps(&self) -> f64 {
        self.fee.get()
    }
    fn orders_per_min(&self) -> u32 {
        30
    }
    fn conf_cap_usd(&self) -> f64 {
        self.cap
    }
    fn size_decimals(&self) -> u32 {
        4
    }
    fn min_base(&self) -> f64 {
        1e-4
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
    fn start_tasks(&self, _feed_stop: Rc<Event>, _notify: NotifyFn, _live: bool) -> Vec<NamedTask> {
        Vec::new()
    }
    fn ready_to_trade(&self) -> bool {
        true
    }
    /// StubVenue has no `px_round`: `_leg_bounds` uses the identity fallback.
    fn px_round(&self, px: f64, _round_up: bool) -> f64 {
        px
    }
    async fn send_taker(&self, _is_buy: bool, _qty: f64, _limit_px: f64, _reduce_only: bool) -> Result<SendResult, VenueError> {
        Err(VenueError::new("AttributeError", "'StubVenue' object has no attribute 'send_taker'"))
    }
    async fn fetch_position(&self) -> Result<f64, VenueError> {
        Ok(0.0)
    }
    async fn fetch_margin(&self) -> Result<Option<MarginSnap>, VenueError> {
        Ok(None)
    }
    async fn fetch_equity(&self) -> Result<Option<(f64, Option<f64>)>, VenueError> {
        Ok(None)
    }
    async fn add_isolated_margin(&self, _usd: f64) -> Result<(), VenueError> {
        Ok(())
    }
    async fn entry_px(&self) -> Result<Option<f64>, VenueError> {
        self.entry.borrow().clone()
    }
    fn late_settlement(&self, _coi: i64) -> Option<TerminalInfo> {
        None
    }
    async fn warm_http(&self) {}
    async fn close(&self) {}
}

/// `StubVenue.set_book(bid, ask, sz=50)`: `apply_hl([[{px: str(bid), sz}], [{px: str(ask), sz}]])`.
fn set_book(b: &SharedBook, bid: f64, ask: f64, sz: f64) {
    set_book_s(b, &repr_f64(bid), &repr_f64(ask), &repr_f64(sz));
}

fn set_book_s(b: &SharedBook, bid: &str, ask: &str, sz: &str) {
    b.borrow_mut().apply_hl(&[RawLevel::new(bid, sz)], &[RawLevel::new(ask, sz)], 0).expect("apply_hl");
}

// ---------------------------------------------------------------------------------------------
// make_cfg / make_engine (test_engine.py:20-65; config.py defaults, config.md §2.5)
// ---------------------------------------------------------------------------------------------

fn venue_conf(key: &str, kind: ConfVenueKind, label: &str, fee: f64, opm: i64) -> VenueConf {
    VenueConf {
        key: key.to_string(),
        kind,
        label: label.to_string(),
        symbol: "ABC".to_string(),
        fee_bps: fee,
        maker_fee_bps: 0.0,
        cap_usd: 1000.0,
        orders_per_min: opm,
        hl_dex: "io".to_string(),
        hl_creds: None,
        lighter_profile: None,
        lighter_creds: None,
        var_wallet: None,
        var_ws_port: 8776,
        var_rest_port: 8777,
        var_cmd_port: 8778,
        var_size_decimals: 2,
        var_max_slippage: 0.001,
    }
}

fn make_cfg(midline: f64, upper: f64, lower: f64, quiet: f64, dir: &std::path::Path) -> Config {
    Config {
        symbol: "ABC".to_string(),
        hedge_venue: "lighter-rh".to_string(),
        entropy: venue_conf("entropy", ConfVenueKind::Hl, "ENTROPY", 0.9, 120),
        hedge: venue_conf("hedge", ConfVenueKind::Lighter, "RH", 0.0, 30),
        midline_bps: midline,
        upper_bps: upper,
        lower_bps: lower,
        midline_window_h: 0.0,
        midline_refresh_min: 15.0,
        dual_track: false,
        midline_sell_bps: midline,
        midline_buy_bps: -midline,
        close_bps: None,
        band_k: None,
        band_window_h: 24.0,
        band_min_bps: None,
        band_max_bps: 40.0,
        take_fraction: 0.5,
        max_order_notional: 500.0,
        min_order_notional: 10.0,
        inventory_scale_bps: 10.0,
        inventory_floor_frac: 0.5,
        premium_persist_sec: 0.0,
        cooldown_sec: 0.0,
        settle_timeout_sec: 5.0,
        leg_slippage_bps: 2.0,
        hedge_slippage_bps: 10.0,
        hedge_leg_slippage_bps: -1.0,
        net_tolerance_base: 0.001,
        max_consecutive_errors: 3,
        rate_limit_pause_sec: 10.0,
        staleness_sec: 10.0,
        entropy_data_gap_sec: 0.0,
        hedge_data_gap_sec: 0.0,
        data_lag_sec: 0.0,
        open_pause_misses: 0,
        open_pause_miss_window_sec: 300.0,
        open_pause_range_bps: 0.0,
        open_pause_range_sec: 60.0,
        open_pause_sec: 300.0,
        reconcile_sec: 15.0,
        venue_probe_sec: 30.0,
        http_keepalive_sec: 10.0,
        leverage: 3,
        max_one_leg_events: 3,
        hedge_quiet_sec: quiet,
        chase_attempts: 2,
        chase_giveback_bps: 1.0,
        oneleg_wait_sec: 0.0,
        oneleg_retry_sec: 2.0,
        oneleg_open_edge_bps: 10.0,
        oneleg_abort_bps: 10.0,
        hedge_open_edge_bound: false,
        no_loss_unwind: false,
        batch_legs: true,
        no_open_windows_et: String::new(),
        no_trade_windows_et: String::new(),
        io_momentum_sec: 0.0,
        io_momentum_bps: 1.0,
        use_bbo: true,
        midline_refresh_sec: 0.0,
        midline_window_hours: 6.0,
        midline_min_change_bps: 1.0,
        midline_alert_bps: 5.0,
        halt_resume_sec: 0.0,
        net_trade_tolerance_usd: 0.0,
        recorder_enabled: true,
        recorder_csv: dir.join("minutes.csv").display().to_string(),
        log_level: "INFO".to_string(),
        status_interval_sec: 30.0,
        trades_csv: dir.join("trades-ABC.csv").display().to_string(),
        dashboard: true,
        log_file: dir.join("engine.log").display().to_string(),
        risk: RiskConf::default(),
        single_leg: SingleLegConf::default(),
        lead_lag: Default::default(),
        no_loss_exit: false,
        exit_min_edge_bps: 0.5,
        take_profit_bps: 0.0,
        take_profit_margin_bps: 0.0,
        entropy_first: false,
        dynamic_caps: false,
        hard_cap_usd: 0.0,
        weights_file: dir.join("weights.yaml").display().to_string(),
        order_margin_frac: 0.0,
        order_cap_frac: 0.0,
        edge_scale_full_bps: 0.0,
        edge_scale_min_frac: 0.3,
        hl_api_url: "https://api.hyperliquid.xyz".to_string(),
        hl_ws_url: "wss://api.hyperliquid.xyz/ws".to_string(),
        fee_guard: FeeGuardMode::Auto,
    }
}

struct T {
    eng: Rc<Engine>,
    e: Rc<Stub>,
    h: Rc<Stub>,
    dir: PathBuf,
}

impl T {
    fn eb(&self) -> SharedBook {
        Rc::clone(&self.e.book)
    }
    fn hb(&self) -> SharedBook {
        Rc::clone(&self.h.book)
    }
    fn set_pos(&self, e: f64, h: f64) {
        let mut st = self.eng.st.borrow_mut();
        st.v[0].position = e;
        st.v[1].position = h;
    }
    fn set_lots(&self, lots: Vec<Lot>, side: i64) {
        let mut st = self.eng.st.borrow_mut();
        st.lots = lots;
        st.lots_side = side;
    }
    fn disarm(&self) {
        self.eng.st.borrow_mut().armed = [None, None];
    }
    /// `run_scan`: the first pass arms, the second fires (premium_persist_sec 0).
    fn run_scan(&self) -> Option<(VenueId, VenueId, ArbPlan)> {
        self.eng.scan(now());
        self.eng.scan(now())
    }
    fn scan_at(&self, t: f64) -> Option<(VenueId, VenueId, ArbPlan)> {
        self.eng.scan(t);
        self.eng.scan(t)
    }
}

fn make_engine_with(midline: f64, upper: f64, lower: f64, quiet: f64, edit: impl FnOnce(&mut Config)) -> T {
    let dir = tmpdir();
    let mut cfg = make_cfg(midline, upper, lower, quiet, &dir);
    edit(&mut cfg);
    let paths = PathPlan::for_mode(RunMode::Live, &cfg, &dir, &dir.join("shadow-logs")).expect("paths");
    let e = Stub::new(E, "ENTROPY");
    let h = Stub::new(H, "RH");
    let eng = Engine::new(cfg, RunMode::Live, paths, e.clone() as Rc<dyn Venue>, h.clone() as Rc<dyn Venue>).expect("engine");
    {
        let mut st = eng.st.borrow_mut();
        st.step = 1e-4;
        st.min_base = 1e-4;
        st.min_notional = 10.0;
    }
    T { eng, e, h, dir }
}

fn make_engine(midline: f64, upper: f64, lower: f64) -> T {
    make_engine_with(midline, upper, lower, 0.0, |_| {})
}

fn lot(q: f64, p: f64) -> Lot {
    Lot { qty: q, prem: p, h: LotH::Absent }
}

fn lot3(q: f64, p: f64, h: f64) -> Lot {
    Lot { qty: q, prem: p, h: LotH::Px(h) }
}

fn std_books(t: &T) {
    set_book(&t.eb(), 100.14, 100.16, 50.0);
    set_book(&t.hb(), 99.99, 100.01, 50.0);
}

/// The standard sell-entropy plan of tests.md §2.6.2 :112.
fn assert_std_plan(best: &Option<(VenueId, VenueId, ArbPlan)>) {
    let (buy, sell, p) = best.clone().expect("fires");
    assert_eq!((buy, sell), (H, E));
    approx(p.qty, 4.9995, 1e-12);
    approx(p.buy_limit, 100.01, 1e-12);
    approx(p.sell_limit, 100.14, 1e-12);
    approx(p.buy_notional, 499.999995, 1e-9);
    approx(p.sell_notional, 500.64993, 1e-9);
    approx(p.exp_edge_usd(), 0.649935, 1e-9);
}

// =============================================================================================
// §2.6.1 Thresholds and inventory ladder
// =============================================================================================

#[test]
fn test_eff_threshold_directions() {
    run(|| async {
        let t = make_engine(5.0, 4.0, 3.0);
        approx(t.eng.eff_threshold(H, E), 9.0, 1e-12);
        // 11-09: the buy side is exact in its own convention (hedge/entropy - 1), no longer `band - midline`
        let buy_thr = |m: f64, band: f64| (1.0 / (1.0 + (m - band) / 1e4) - 1.0) * 1e4;
        approx(t.eng.eff_threshold(E, H), buy_thr(5.0, 3.0), 1e-12);
        for m in [-7.0, 0.0, 12.5, 140.0, -270.0] {
            t.eng.cfg.borrow_mut().midline_bps = m;
            approx(t.eng.eff_threshold(H, E), m + 4.0, 1e-12);
            approx(t.eng.eff_threshold(E, H), buy_thr(m, 3.0), 1e-12);
        }
        // far from parity the old rule opened early: at a -270 midline, band 3 means entropy/hedge - 1 <= -273,
        // i.e. hedge/entropy - 1 >= +280.66, not +273
        approx(t.eng.eff_threshold(E, H), 280.6622, 1e-3);
        // and the test the scan applies is the same statement as "premium (e/h) at or below midline - band"
        let thr = t.eng.eff_threshold(E, H) / 1e4;
        approx(1.0 / (1.0 + thr) - 1.0, -273.0 / 1e4, 1e-12);
    })
}

#[test]
fn test_inventory_ladder() {
    run(|| async {
        let t = make_engine(5.0, 4.0, 3.0);
        set_book(&t.eb(), 99.9, 100.1, 50.0);
        set_book(&t.hb(), 99.9, 100.1, 50.0);
        approx(t.eng.inv_add_bps(E, H), 0.0, 0.0);
        t.set_pos(90.0, 0.0);
        let v = t.eng.inv_add_bps(E, H);
        approx(v, 8.0, 1e-9);
        approx(t.eng.inv_add_bps(H, E), 0.0, 0.0);
        t.set_pos(90.0, -90.0);
        approx(t.eng.inv_add_bps(E, H), v, 1e-12); // max of the two ramps, not their sum
        // cap 0 -> 0
        t.eng.st.borrow_mut().v[0].cap_usd = 0.0;
        t.eng.st.borrow_mut().v[1].cap_usd = 0.0;
        approx(t.eng.inv_add_bps(E, H), 0.0, 0.0);
    })
}

#[test]
fn test_dual_track_uses_each_sides_own_median() {
    run(|| async {
        let t = make_engine(5.0, 4.0, 3.0);
        {
            let mut c = t.eng.cfg.borrow_mut();
            c.midline_window_h = 12.0;
            c.dual_track = true;
            c.midline_buy_bps = -5.0;
        }
        {
            let mut st = t.eng.st.borrow_mut();
            for i in 0..120 {
                let ts = T0 - 60.0 * i as f64;
                st.prem_hist.push_back((ts, 5.0));
                st.sell_hist.push_back((ts, 3.0 + (i % 3) as f64));
                st.buy_hist.push_back((ts, -8.0 + (i % 3) as f64));
            }
        }
        msgs();
        t.eng.refresh_midline(T0);
        approx(t.eng.cfg.borrow().midline_sell_bps, 4.0, 1e-12);
        approx(t.eng.cfg.borrow().midline_buy_bps, -7.0, 1e-12);
        approx(t.eng.eff_threshold(H, E), 8.0, 1e-12);
        approx(t.eng.eff_threshold(E, H), -4.0, 1e-12);
        assert!(has(
            &msgs(),
            "[MIDLINE] dual: sell edge +5.00 -> +4.00 (hurdle +8.00), buy edge -5.00 -> -7.00 (hurdle -4.00); mid +5.00 (120 min, 12h)"
        ));
        t.eng.cfg.borrow_mut().dual_track = false;
        approx(t.eng.eff_threshold(H, E), 9.0, 1e-12);
        approx(t.eng.eff_threshold(E, H), (1.0 / (1.0 + 2.0 / 1e4) - 1.0) * 1e4, 1e-12);
    })
}

#[test]
fn test_close_bps_unwinds_near_midline_and_caps_at_position() {
    run(|| async {
        let t = make_engine(5.0, 4.0, 3.0);
        set_book(&t.eb(), 100.055, 100.075, 50.0);
        set_book(&t.hb(), 99.99, 100.01, 50.0);
        t.set_pos(1.0, -1.0);
        assert!(t.run_scan().is_none());
        let t2 = make_engine_with(5.0, 4.0, 3.0, 0.0, |c| c.close_bps = Some(-1.0));
        set_book(&t2.eb(), 100.055, 100.075, 50.0);
        set_book(&t2.hb(), 99.99, 100.01, 50.0);
        t2.set_pos(1.0, -1.0);
        let (buy, sell, p) = t2.run_scan().expect("fires");
        assert_eq!((buy, sell), (H, E));
        approx(p.qty, 1.0, 1e-12);
        approx(p.buy_limit, 100.01, 1e-12);
        approx(p.sell_limit, 100.055, 1e-12);
        approx(p.exp_edge_usd(), 0.045, 1e-9);
        t2.set_pos(0.0, 0.0);
        assert!(t2.run_scan().is_none());
        t2.set_pos(-1.0, 1.0);
        assert!(t2.run_scan().is_none());
    })
}

// =============================================================================================
// §2.6.2 `_scan` gate order
// =============================================================================================

#[test]
fn test_scan_fires_sell_entropy_above_band() {
    run(|| async {
        let t = make_engine(5.0, 4.0, 3.0);
        std_books(&t);
        assert!(t.eng.scan(now()).is_none()); // the first pass arms
        assert!(t.eng.st.borrow().armed[Direction::SellEntropy.idx()].is_some());
        let best = t.eng.scan(now());
        assert_std_plan(&best);
        approx(best.unwrap().2.top_premium_bps, 12.9987001299870, 1e-6);
    })
}

#[test]
fn test_scan_quiet_inside_band() {
    run(|| async {
        let t = make_engine(5.0, 4.0, 3.0);
        set_book(&t.eb(), 100.04, 100.06, 50.0);
        set_book(&t.hb(), 99.99, 100.01, 50.0);
        assert!(t.run_scan().is_none());
    })
}

#[test]
fn test_scan_fires_buy_entropy_below_band() {
    run(|| async {
        let t = make_engine(5.0, 4.0, 3.0);
        set_book(&t.eb(), 99.94, 99.96, 50.0);
        set_book(&t.hb(), 99.99, 100.01, 50.0);
        let (buy, sell, p) = t.run_scan().expect("fires");
        assert_eq!((buy, sell), (E, H));
        approx(p.qty, 5.002, 1e-12);
        approx(p.buy_limit, 99.96, 1e-12);
        approx(p.sell_limit, 99.99, 1e-12);
        approx(p.top_premium_bps, 3.0012004801920, 1e-6);
        approx(p.exp_edge_usd(), 0.15006, 1e-9);
    })
}

#[test]
fn test_scan_respects_position_caps() {
    run(|| async {
        let t = make_engine(0.0, 1.0, 1.0);
        std_books(&t);
        t.set_pos(-100.0, 100.0);
        msgs();
        assert!(t.run_scan().is_none());
        assert!(has(&msgs(), "sell_entropy blocked by position caps (headroom $0)"));
    })
}

#[test]
fn test_scan_skips_when_entropy_quote_runs_toward_hedge() {
    run(|| async {
        let mom = |c: &mut Config| {
            c.io_momentum_sec = 2.0;
            c.io_momentum_bps = 1.0;
        };
        let t = make_engine_with(5.0, 4.0, 3.0, 0.0, mom);
        set_book(&t.eb(), 100.20, 100.22, 50.0);
        set_book(&t.hb(), 99.99, 100.01, 50.0);
        set_book(&t.eb(), 100.14, 100.16, 50.0);
        msgs();
        assert!(t.run_scan().is_none());
        assert!(has(&msgs(), "sell_entropy deferred: Entropy quote moved 6.0bps toward the hedge in 2.0s"));
        let t2 = make_engine_with(5.0, 4.0, 3.0, 0.0, mom);
        std_books(&t2);
        assert_std_plan(&t2.run_scan());
    })
}

#[test]
fn test_no_trade_window_pauses_all_slices() {
    run(|| async {
        // 2026-09-28 is a Monday; ET = EDT (UTC-4)
        let at = |h: u32, m: u32| chrono::NaiveDate::from_ymd_opt(2026, 9, 28).unwrap().and_hms_opt(h + 4, m, 0).unwrap().and_utc().timestamp() as f64;
        set_wall(at(9, 31));
        let t = make_engine_with(5.0, 4.0, 3.0, 0.0, |c| c.no_trade_windows_et = "09:30-09:35".to_string());
        std_books(&t);
        t.set_pos(0.5, -0.5);
        msgs();
        assert!(t.scan_at(at(9, 31)).is_none());
        assert!(has(&msgs(), "US open no-trade window (ET 09:30-09:35): paused"));
        assert!(t.scan_at(at(9, 36)).is_some());
    })
}

#[test]
fn test_scan_skips_gap_opened_by_hedge_move() {
    run(|| async {
        let t = make_engine_with(5.0, 4.0, 3.0, 0.3, |_| {});
        std_books(&t);
        assert!(t.run_scan().is_none());
        assert!(t.eng.st.borrow().poke_due.is_some()); // poke after the quiet remainder
        t.hb().borrow_mut().top_change_ts -= 1.0;
        assert_std_plan(&t.run_scan());
    })
}

#[test]
fn test_no_open_window_blocks_new_positions_only() {
    run(|| async {
        let w = parse_windows("09:15-09:45,15:45-16:15").unwrap();
        assert_eq!(w, vec![(555, 585), (945, 975)]);
        assert_eq!(parse_windows("").unwrap(), vec![]);
        assert_eq!(parse_windows(" , ").unwrap(), vec![]);
        assert!(parse_windows("09:15").is_err());
        assert!(parse_windows("09:15-09:45-10:00").is_err());
        assert!(parse_windows("9x:15-09:45").is_err());
        let ts = |d: u32, h: u32, m: u32| chrono::NaiveDate::from_ymd_opt(2026, 9, d).unwrap().and_hms_opt(h + 4, m, 0).unwrap().and_utc().timestamp() as f64;
        assert!(in_no_open_window(ts(28, 9, 30), &w)); // Monday open
        assert!(!in_no_open_window(ts(28, 9, 45), &w)); // end exclusive
        assert!(in_no_open_window(ts(28, 16, 0), &w)); // close
        assert!(!in_no_open_window(ts(26, 9, 30), &w)); // Saturday
    })
}

#[test]
fn test_net_trade_tolerance_lets_slices_through_while_hedging() {
    run(|| async {
        let t = make_engine_with(5.0, 4.0, 3.0, 0.0, |c| c.net_trade_tolerance_usd = 25.0);
        std_books(&t);
        t.eng.st.borrow_mut().min_notional = 11.0;
        t.set_pos(-0.06, -0.10);
        assert!(t.run_scan().is_some());
        approx(t.eng.net_tol(), 11.0 * 1.05 / 100.15, 1e-15);
        approx(t.eng.net_tol(), 0.115327, 1e-6);
        approx(t.eng.trade_net_tol(), 0.249626, 1e-6);
        t.set_pos(-0.06, -0.30);
        msgs();
        assert!(t.run_scan().is_none());
        assert!(has(&msgs(), "sell_entropy deferred: net delta not hedged yet"));
    })
}

#[test]
fn test_scan_paused_while_a_read_waits_for_confirmation() {
    run(|| async {
        let t = make_engine(5.0, 4.0, 3.0);
        std_books(&t);
        t.eng.st.borrow_mut().reconcile_pending[1] = Some(PendingRead { chain: -1.0, first_seen: now(), last_traded_ts: 0.0 });
        msgs();
        assert!(t.run_scan().is_none());
        assert!(has(&msgs(), "sell_entropy deferred: a position read waits for confirmation"));
        t.eng.st.borrow_mut().reconcile_pending[1] = None;
        assert!(t.run_scan().is_some());
    })
}

#[test]
fn test_no_new_slice_while_an_outcome_is_unknown() {
    run(|| async {
        let t = make_engine(5.0, 4.0, 3.0);
        std_books(&t);
        t.eng.st.borrow_mut().unresolved_ts[1] = Some(now());
        msgs();
        assert!(t.run_scan().is_none());
        assert!(has(&msgs(), "sell_entropy deferred: an order's outcome is unknown"));
    })
}

#[test]
fn test_gates_busy_limited_budget_and_stale_books() {
    run(|| async {
        let t = make_engine(5.0, 4.0, 3.0);
        std_books(&t);
        assert!(t.eng.scan(now()).is_none()); // arms
        // G7: a held lock (no disarm)
        let g = t.eng.lock(H).try_acquire().expect("free");
        assert!(t.eng.scan(now()).is_none());
        drop(g);
        assert!(t.eng.st.borrow().armed[0].is_some());
        // G8: reactive pause
        t.eng.mark_limited(E, None, "rate limited");
        assert!(t.eng.scan(now()).is_none());
        t.eng.st.borrow_mut().venue_limited_until = [0.0, 0.0];
        // G9: budget (30/min); a send exactly 60.0 s old still counts
        for _ in 0..30 {
            t.eng.st.borrow_mut().sends[1].push_back(now() - 60.0);
        }
        msgs();
        assert!(t.eng.scan(now()).is_none());
        assert!(has(&msgs(), "sell_entropy deferred: venue order budget exhausted"));
        t.eng.st.borrow_mut().sends[1].clear();
        // G10: book predates the venue's last trade
        let lu = t.hb().borrow().last_update_ts;
        t.eng.st.borrow_mut().v[1].last_traded_ts = lu;
        assert!(t.eng.scan(now()).is_none());
        t.eng.st.borrow_mut().v[1].last_traded_ts = 0.0;
        // armed through all of it (Q-arm): fires at once
        assert_std_plan(&t.eng.scan(now()));
    })
}

#[test]
fn test_skiplog_is_one_global_throttle() {
    run(|| async {
        let t = make_engine(5.0, 4.0, 3.0);
        msgs();
        t.eng.skiplog("a %s", &["x".into()]);
        t.eng.skiplog("b %s", &["y".into()]);
        assert_eq!(msgs(), vec!["a x".to_string()]);
        tokio::time::advance(std::time::Duration::from_millis(2000)).await;
        t.eng.skiplog("b %s", &["y".into()]);
        assert_eq!(msgs(), vec!["b y".to_string()]);
    })
}

#[test]
fn test_margin_rx_knows_lighter_invalid_balance() {
    let r = |status: &str, err: Option<&str>| SendResult {
        status: status.to_string(),
        filled_base: 0.0,
        avg_px: None,
        err: err.map(str::to_string),
        unresolved: false,
        coi: None,
    };
    assert!(is_margin_reject(&r("canceled-invalid-balance", None)));
    assert!(is_margin_reject(&r("send-failed", Some("canceled-margin-not-allowed"))));
    assert!(is_margin_reject(&r("x", Some("Insufficient Collateral"))));
    assert!(!is_margin_reject(&r("canceled-too-much-slippage", None)));
}

#[test]
fn test_snap_position_uses_the_venue_step() {
    run(|| async {
        let t = make_engine(5.0, 4.0, 3.0);
        t.set_pos(0.00004, 0.0);
        t.eng.snap_position(E);
        assert_eq!(t.eng.position(E), 0.0);
        t.set_pos(0.0006, 0.0);
        t.eng.snap_position(E);
        assert_eq!(t.eng.position(E), 0.0006);
    })
}

// =============================================================================================
// §2.6.3 Midline
// =============================================================================================

#[test]
fn test_rolling_midline_follows_the_window_median() {
    run(|| async {
        let t = make_engine(5.0, 4.0, 3.0);
        t.eng.cfg.borrow_mut().midline_window_h = 12.0;
        for i in 0..30 {
            t.eng.st.borrow_mut().prem_hist.push_back((T0 - 60.0 * i as f64, -20.0));
        }
        assert!(t.eng.refresh_midline(T0).is_none());
        approx(t.eng.cfg.borrow().midline_bps, 5.0, 0.0);
        t.eng.st.borrow_mut().prem_hist.clear();
        for i in 0..120 {
            t.eng.st.borrow_mut().prem_hist.push_back((T0 - 60.0 * i as f64, -20.0 + (i % 5) as f64));
        }
        t.eng.st.borrow_mut().prem_hist.push_back((T0 - 1.0, -600.0));
        t.eng.st.borrow_mut().armed = [Some(1.0), Some(2.0)];
        msgs();
        assert_eq!(t.eng.refresh_midline(T0), Some(-18.0));
        approx(t.eng.cfg.borrow().midline_bps, -18.0, 0.0);
        assert_eq!(t.eng.st.borrow().armed, [None, None]);
        assert!(has(&msgs(), "[MIDLINE] +5.00 -> -18.00 bps (median of 121 min, window 12h) band now [-21.00, -14.00]"));
        // unchanged (< 0.1 bps): no log, no disarm
        t.eng.st.borrow_mut().armed = [Some(1.0), None];
        assert_eq!(t.eng.refresh_midline(T0), Some(-18.0));
        assert!(msgs().is_empty());
        assert_eq!(t.eng.st.borrow().armed[0], Some(1.0));
        t.eng.st.borrow_mut().prem_hist.push_front((T0 - 13.0 * 3600.0, 999.0));
        t.eng.refresh_midline(T0);
        assert!(t.eng.st.borrow().prem_hist.iter().all(|(ts, _)| *ts >= T0 - 12.0 * 3600.0));
    })
}

#[test]
fn test_no_opening_slices_while_the_midline_window_is_cold() {
    run(|| async {
        let t = make_engine(5.0, 4.0, 3.0);
        t.eng.cfg.borrow_mut().midline_window_h = 12.0;
        std_books(&t);
        assert!(t.eng.midline_cold());
        msgs();
        assert!(t.run_scan().is_none());
        assert!(has(&msgs(), "sell_entropy deferred: midline window has 0/60 minutes"));
        t.set_pos(1.0, -1.0);
        assert_std_plan(&t.run_scan());
        for i in 0..60 {
            t.eng.st.borrow_mut().prem_hist.push_back((now() - i as f64, 0.0));
        }
        assert!(t.eng.midline_cold());
        assert!(t.eng.refresh_midline(now()).is_some());
        assert!(!t.eng.midline_cold());
    })
}

#[test]
fn test_opening_on_the_static_midline_after_the_cold_gate_clears() {
    run(|| async {
        let t = make_engine_with(0.0, 20.0, 20.0, 0.0, |c| {
            c.midline_window_h = 12.0;
            c.inventory_scale_bps = 0.0;
        });
        set_book(&t.eb(), 101.00, 101.02, 1000.0);
        set_book(&t.hb(), 99.99, 100.00, 1000.0);
        let n = now();
        for i in 0..59 {
            t.eng.st.borrow_mut().prem_hist.push_back((n - 60.0 * (60 - i) as f64, 100.0));
        }
        assert!(t.eng.refresh_midline(n - 60.0).is_none());
        t.eng.st.borrow_mut().prem_hist.push_back((n, 100.0));
        assert!(t.eng.midline_cold());
        msgs();
        assert!(t.run_scan().is_none());
        assert!(has(&msgs(), "sell_entropy deferred: midline window has 60/60 minutes"));
    })
}

#[test]
fn test_dust_position_turns_an_opening_slice_into_a_reducing_one() {
    run(|| async {
        let t = make_engine_with(0.0, 20.0, 20.0, 0.0, |c| {
            c.midline_window_h = 12.0;
            c.inventory_scale_bps = 0.0;
            c.no_loss_exit = true;
        });
        set_book(&t.eb(), 101.00, 101.02, 1000.0);
        set_book(&t.hb(), 99.99, 100.00, 1000.0);
        t.set_pos(0.05, 0.0);
        assert!(t.eng.midline_cold());
        assert!(!t.eng.reduces_entropy(H, E)); // $5 of dust counts as flat
        let best = t.run_scan();
        assert!(best.is_none() || best.unwrap().2.qty <= 0.05 + 1e-9);
    })
}

#[test]
fn test_seed_midline_history_from_the_recorder_csv() {
    run(|| async {
        let t = make_engine(5.0, 4.0, 3.0);
        t.eng.cfg.borrow_mut().midline_window_h = 1.0;
        let path = t.eng.paths.midline_seed_csv.clone();
        let n = now() as i64;
        let mut s = String::from("minute_ts,time_utc,premium_mean_bps,sell_edge_mean_bps,buy_edge_mean_bps\r\n");
        s += &format!("{},x,1.5,2.5,-3.5\r\n", n - 7200); // older than the window
        s += &format!("{},x,1.25,2.0,-3.0\r\n", n - 120);
        s += &format!("{},x,bad,2.0,-3.0\r\n", n - 60); // ValueError: skipped
        s += &format!("{},x,2.0,3.0,-4.0\r\n", n);
        std::fs::write(&path, s).unwrap();
        msgs();
        t.eng.seed_midline_history();
        let st = t.eng.st.borrow();
        assert_eq!(st.prem_hist.iter().cloned().collect::<Vec<_>>(), vec![((n - 120) as f64, 1.25), (n as f64, 2.0)]);
        assert_eq!(st.buy_hist.back().copied(), Some((n as f64, -4.0)));
        drop(st);
        assert!(has(&msgs(), &format!("[MIDLINE] seeded 2 minutes from {}", path.display())));
    })
}

// ---------------------------------------------------------------------------------------------
// Rolling band (thresholds.band_k; test_engine.py:1071-1213)
// ---------------------------------------------------------------------------------------------

/// `_band_engine`: band 1/1 (the floor), midline 0, rolling midline 12 h, band_window_h 2 h by default
/// (the band needs >= 90% of the window's minutes, 108, before it may move).
fn band_engine(k: f64, window_h: f64) -> T {
    make_engine_with(0.0, 1.0, 1.0, 0.0, |c| {
        c.band_k = Some(k);
        c.band_window_h = window_h;
        c.band_max_bps = 40.0;
        c.midline_window_h = 12.0;
    })
}

fn push_dev(t: &T, ts: impl Iterator<Item = f64>, d: f64) {
    t.eng.st.borrow_mut().dev_hist.extend(ts.map(|x| (x, d)));
}

#[test]
fn test_rolling_band_seed_replays_the_midline_and_uses_the_close_premium() {
    run(|| async {
        let t = band_engine(1.0, 24.0);
        let n = (now() as i64) / 60 * 60;
        let path = t.eng.paths.midline_seed_csv.clone();
        let mut s = String::from("minute_ts,premium_mean_bps,premium_close_bps,sell_edge_mean_bps,buy_edge_mean_bps\n");
        for i in (1..=36 * 60).rev() {
            let (mean, d) = if i > 12 * 60 { (10.0, 0.8) } else { (20.0, 2.0) };
            let close = if i % 2 == 1 { mean + d } else { mean - d };
            s += &format!("{},{},{},0,0\n", n - 60 * i, repr_f64(mean), repr_f64(close));
        }
        std::fs::write(&path, s).unwrap();
        msgs();
        t.eng.seed_midline_history();
        assert!(has(&msgs(), &format!("[MIDLINE] seeded 720 minutes from {} (+1440 band samples)", path.display())));
        let dev: Vec<(f64, f64)> = t.eng.st.borrow().dev_hist.iter().copied().collect();
        assert_eq!(dev.len(), 1440);
        assert!(dev.windows(2).all(|w| w[0].0 <= w[1].0) && dev[0].0 >= (n - 24 * 3600 - 60) as f64);
        let at = |ts: i64| dev.iter().find(|x| x.0 == ts as f64).expect("sample").1;
        // 20 h before now: mean 10 for the whole 12 h midline window -> dev 0.8
        approx(at(n - 20 * 3600), 0.8, 1e-9);
        approx(at(n - 20 * 3600 + 60), 0.8, 1e-9);
        // the last 6 h: the 12 h window is all +20 -> dev 2.0
        approx(at(n - 60), 2.0, 1e-9);
        approx(at(n - 5 * 3600), 2.0, 1e-9);
        // right after the shift the rolling median still says 10: the close at 22/18 reads 12/8
        assert!(at(n - 12 * 3600 + 60) > 5.0);
        t.eng.refresh_band(n as f64); // 1440 samples >= 90% of 24 h: the band moves
        assert!(t.eng.cfg.borrow().upper_bps > 1.0);
        let gap = band_engine(1.0, 24.0);
        push_dev(&gap, (1..=1000).rev().map(|i| (n - 60 * i) as f64), 5.0); // 1000 < 1296: partial window
        gap.eng.refresh_band(n as f64);
        assert_eq!(gap.eng.cfg.borrow().upper_bps, 1.0);
    })
}

#[test]
fn test_rolling_band_follows_live_samples_through_the_midline_loop_path() {
    run(|| async {
        let t = band_engine(2.0, 2.0);
        let n = now();
        t.eng.st.borrow_mut().prem_hist.extend((1..=720).rev().map(|i| (n - 60.0 * i as f64, 0.0))); // warm at 0
        let ds = [1.0, 1.0, 2.0, 3.0, 10.0];
        for (j, i) in (1..=120).rev().enumerate() {
            let d: f64 = ds[j % 5];
            set_book(&t.hb(), 99.99, 100.01, 50.0);
            let m = 100.0 * (1.0 + d / 1e4);
            set_book(&t.eb(), m - 0.01, m + 0.01, 50.0); // mid premium = d bps
            t.eng.sample_premium(n - 60.0 * i as f64);
        }
        assert_eq!(t.eng.st.borrow().dev_hist.len(), 120);
        t.eng.refresh_midline(n);
        assert_eq!((t.eng.cfg.borrow().upper_bps, t.eng.cfg.borrow().lower_bps), (4.0, 4.0));
        t.eng.cfg.borrow_mut().band_k = Some(1.0);
        t.eng.refresh_band(n + 1.0);
        assert_eq!(t.eng.cfg.borrow().upper_bps, 2.0);
        let mid = t.eng.cfg.borrow().midline_bps;
        approx(t.eng.eff_threshold(H, E), mid + 2.0, 1e-12); // the hurdle moved with it
    })
}

#[test]
fn test_rolling_band_samples_only_once_the_midline_window_is_warm() {
    run(|| async {
        let t = band_engine(1.0, 2.0);
        std_books(&t);
        let n = now();
        t.eng.st.borrow_mut().prem_hist.extend((1..=58).rev().map(|i| (n - 60.0 * i as f64, 0.0)));
        t.eng.sample_premium(n); // 59 samples: cold
        assert!(t.eng.st.borrow().dev_hist.is_empty());
        t.eng.sample_premium(n + 1.0); // 60: warm
        assert_eq!(t.eng.st.borrow().dev_hist.len(), 1);
        let off = make_engine_with(0.0, 1.0, 1.0, 0.0, |c| c.midline_window_h = 12.0); // band_k None
        std_books(&off);
        off.eng.st.borrow_mut().prem_hist.extend((1..=100).map(|i| (n - 60.0 * i as f64, 0.0)));
        off.eng.sample_premium(n);
        assert!(off.eng.st.borrow().dev_hist.is_empty());
    })
}

#[test]
fn test_rolling_band_drops_samples_older_than_the_window() {
    run(|| async {
        let t = band_engine(1.0, 2.0);
        let n = now();
        push_dev(&t, (1..=100).rev().map(|i| n - 30.0 * 3600.0 - 60.0 * i as f64), 500.0);
        push_dev(&t, (1..=120).rev().map(|i| n - 60.0 * i as f64), 5.0);
        t.eng.refresh_band(n);
        assert_eq!(t.eng.st.borrow().dev_hist.len(), 120);
        assert_eq!(t.eng.cfg.borrow().upper_bps, 5.0);
    })
}

#[test]
fn test_rolling_band_clamps_floor_and_cap_and_rearms() {
    run(|| async {
        let t = band_engine(1.0, 2.0);
        let n = now();
        t.eng.st.borrow_mut().armed = [Some(n), Some(n)];
        push_dev(&t, (1..=120).rev().map(|i| n - 60.0 * i as f64), 0.3); // calmer than the floor
        t.eng.refresh_band(n);
        assert_eq!(t.eng.cfg.borrow().upper_bps, 1.0);
        assert_eq!(t.eng.st.borrow().armed, [Some(n), Some(n)]); // nothing moved, still armed
        t.eng.st.borrow_mut().dev_hist.clear();
        push_dev(&t, (1..=120).rev().map(|i| n - 60.0 * i as f64), 90.0); // wild: capped at 40
        t.eng.refresh_band(n);
        assert_eq!((t.eng.cfg.borrow().upper_bps, t.eng.cfg.borrow().lower_bps), (40.0, 40.0));
        assert_eq!(t.eng.st.borrow().armed, [None, None]); // moved: re-armed
    })
}

#[test]
fn test_rolling_band_narrows_to_band_min_bps() {
    run(|| async {
        // Configured band 15/15 with band_min_bps = 6 allows narrowing below 15 down to 6.
        let t = make_engine_with(0.0, 15.0, 15.0, 0.0, |c| {
            c.band_k = Some(1.0);
            c.band_window_h = 2.0;
            c.band_min_bps = Some(6.0);
            c.band_max_bps = 40.0;
            c.midline_window_h = 12.0;
        });
        let n = now();
        // Partial window (< 90% of 120 min = 108) keeps configured band 15.
        push_dev(&t, (1..=100).rev().map(|i| n - 60.0 * i as f64), 8.0);
        t.eng.refresh_band(n);
        assert_eq!((t.eng.cfg.borrow().upper_bps, t.eng.cfg.borrow().lower_bps), (15.0, 15.0));

        // Full window with med_dev = 10 narrows from 15 to 10 and re-arms.
        t.eng.st.borrow_mut().dev_hist.clear();
        t.eng.st.borrow_mut().armed = [Some(n), Some(n)];
        push_dev(&t, (1..=120).rev().map(|i| n - 60.0 * i as f64), 10.0);
        msgs();
        t.eng.refresh_band(n);
        assert_eq!((t.eng.cfg.borrow().upper_bps, t.eng.cfg.borrow().lower_bps), (10.0, 10.0));
        assert_eq!(t.eng.st.borrow().armed, [None, None]);
        assert!(has(&msgs(), "[BAND] +15.00/+15.00 -> +10.00/+10.00 bps (1 x median|dev| 10.00 over 120 min, floor 6/6, cap 40)"));

        // Calmer than band_min_bps clamps at 6.0 (not below 6).
        t.eng.st.borrow_mut().dev_hist.clear();
        push_dev(&t, (1..=120).rev().map(|i| n - 60.0 * i as f64), 3.0);
        t.eng.refresh_band(n + 60.0);
        assert_eq!((t.eng.cfg.borrow().upper_bps, t.eng.cfg.borrow().lower_bps), (6.0, 6.0));
        approx(t.eng.eff_threshold(H, E), 6.0, 1e-12);

        // Wild volatility still widens up to band_max_bps = 40.0.
        t.eng.st.borrow_mut().dev_hist.clear();
        push_dev(&t, (1..=120).rev().map(|i| n - 60.0 * i as f64), 60.0);
        t.eng.refresh_band(n + 120.0);
        assert_eq!((t.eng.cfg.borrow().upper_bps, t.eng.cfg.borrow().lower_bps), (40.0, 40.0));

        // Without band_min_bps (None): floor stays at configured 15.0 (unchanged behaviour).
        let legacy = make_engine_with(0.0, 15.0, 15.0, 0.0, |c| {
            c.band_k = Some(1.0);
            c.band_window_h = 2.0;
            c.band_min_bps = None;
            c.band_max_bps = 40.0;
            c.midline_window_h = 12.0;
        });
        push_dev(&legacy, (1..=120).rev().map(|i| n - 60.0 * i as f64), 3.0);
        legacy.eng.refresh_band(n);
        assert_eq!((legacy.eng.cfg.borrow().upper_bps, legacy.eng.cfg.borrow().lower_bps), (15.0, 15.0));
    })
}

#[test]
fn test_rolling_band_is_inert_for_dual_track_off_and_while_a_lock_is_held() {
    run(|| async {
        let n = now();
        let off = make_engine(0.0, 1.0, 1.0); // band_k None
        push_dev(&off, (1..=120).rev().map(|i| n - 60.0 * i as f64), 5.0);
        off.eng.refresh_band(n);
        assert_eq!(off.eng.cfg.borrow().upper_bps, 1.0);
        let dual = band_engine(1.0, 2.0);
        dual.eng.cfg.borrow_mut().dual_track = true;
        push_dev(&dual, (1..=120).rev().map(|i| n - 60.0 * i as f64), 5.0);
        dual.eng.refresh_band(n);
        assert_eq!(dual.eng.cfg.borrow().upper_bps, 1.0);
        let busy = band_engine(1.0, 2.0);
        push_dev(&busy, (1..=120).rev().map(|i| n - 60.0 * i as f64), 5.0);
        let g = busy.eng.lock(E).try_acquire().expect("lock");
        busy.eng.refresh_band(n);
        assert_eq!(busy.eng.cfg.borrow().upper_bps, 1.0); // deferred while executing
        drop(g);
        busy.eng.refresh_band(n);
        assert_eq!(busy.eng.cfg.borrow().upper_bps, 5.0);
    })
}

#[test]
fn test_rolling_band_logs_moves_and_an_hourly_floor_line() {
    run(|| async {
        let t = band_engine(1.0, 2.0);
        let n = now();
        push_dev(&t, (1..=120).rev().map(|i| n - 60.0 * i as f64), 0.5);
        msgs();
        t.eng.refresh_band(n); // at the floor: hourly line
        t.eng.refresh_band(n + 60.0); // within the hour: quiet
        push_dev(&t, (1..300).map(|i| n + 60.0 * i as f64), 3.0);
        t.eng.refresh_band(n + 300.0 * 60.0); // moves: [BAND] line
        let lines: Vec<String> = msgs().into_iter().filter(|m| m.contains("[BAND]")).collect();
        assert_eq!(
            lines,
            vec![
                "[BAND] unchanged +1.00/+1.00 bps (1 x median|dev| 0.50 over 120 min, floor 1/1)".to_string(),
                "[BAND] +1.00/+1.00 -> +3.00/+3.00 bps (1 x median|dev| 3.00 over 120 min, floor 1/1, cap 40)".to_string(),
            ]
        );
    })
}

#[test]
fn test_rolling_band_moves_before_the_midline_line() {
    run(|| async {
        let t = band_engine(1.0, 2.0);
        let n = now();
        t.eng.st.borrow_mut().prem_hist.extend((0..120).rev().map(|i| (n - 60.0 * i as f64, 10.0)));
        push_dev(&t, (0..120).rev().map(|i| n - 60.0 * i as f64), 5.0);
        msgs();
        assert_eq!(t.eng.refresh_midline(n), Some(10.0));
        assert_eq!(
            msgs(),
            vec![
                "[BAND] +1.00/+1.00 -> +5.00/+5.00 bps (1 x median|dev| 5.00 over 120 min, floor 1/1, cap 40)".to_string(),
                "[MIDLINE] +0.00 -> +10.00 bps (median of 120 min, window 12h) band now [+5.00, +15.00]".to_string(),
            ]
        );
    })
}

#[test]
fn test_rolling_band_refreshes_every_minute_from_the_midline_loop() {
    run(|| async {
        let t = band_engine(1.0, 2.0);
        t.eng.cfg.borrow_mut().midline_refresh_min = 600.0; // the midline refresh is not due
        let n = now();
        push_dev(&t, (0..120).rev().map(|i| n - 60.0 * i as f64), 5.0);
        let eng = Rc::clone(&t.eng);
        let task = tokio::task::spawn_local(async move { eng.midline_loop().await });
        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
        assert_eq!(t.eng.cfg.borrow().upper_bps, 1.0);
        tokio::time::sleep(std::time::Duration::from_secs(40)).await;
        assert_eq!(t.eng.cfg.borrow().upper_bps, 5.0);
        t.eng.stop.set();
        task.await.unwrap();
    })
}

// =============================================================================================
// §2.6.4 Order size, dynamic caps, ledger, edge scaling
// =============================================================================================

fn risk_engine(edit: impl FnOnce(&mut RiskConf)) -> T {
    let t = make_engine_with(0.0, 1.0, 1.0, 0.0, |c| {
        c.leverage = 5;
        let mut rc = RiskConf { enabled: true, ..RiskConf::default() };
        edit(&mut rc);
        c.risk = rc;
    });
    std_books(&t);
    let n = now();
    for (i, venue, mmr) in [(0usize, "hl", 1.0 / 12.0), (1, "lighter", 0.12)] {
        t.eng.st.borrow_mut().v[i].margin = Some(MarginSnap {
            leg: Leg { venue: venue.to_string(), symbol: "X".to_string(), side: 0, qty: 0.0, mark: 0.0, liq_px: None, equity: 0.0, mmr, liq_fee: 0.0 },
            free: 1000.0,
            equity: 1000.0,
            ts: n,
        });
    }
    t
}

fn set_free(t: &T, i: usize, free: f64) {
    t.eng.st.borrow_mut().v[i].margin.as_mut().unwrap().free = free;
}

fn dyn_engine(weights: &str) -> T {
    let t = risk_engine(|rc| {
        rc.reserve_usd = 20.0;
        rc.hedge_reserve_usd = 50.0;
    });
    t.eng.cfg.borrow_mut().dynamic_caps = true;
    std::fs::write(&t.eng.paths.weights_file, weights).unwrap();
    let n = now();
    let mut st = t.eng.st.borrow_mut();
    for i in 0..2 {
        st.v[i].equity = Some(550.0);
        st.v[i].free = Some(250.0);
        st.eq_ok_ts[i] = n;
    }
    drop(st);
    t
}

const W1: &str = "buffer_hl: 20\nbuffer_lighter: 50\nweights:\n  ABC: 0.35\n";

#[test]
fn test_dynamic_cap_from_weights_and_weaker_venue() {
    run(|| async {
        let t = dyn_engine(W1);
        msgs();
        t.eng.update_caps(now()).unwrap();
        approx(t.eng.st.borrow().v[0].cap_usd, 875.0, 1e-9);
        approx(t.eng.st.borrow().v[1].cap_usd, 875.0, 1e-9);
        t.eng.st.borrow_mut().v[1].equity = Some(480.0);
        t.eng.update_caps(now()).unwrap();
        approx(t.eng.st.borrow().v[0].cap_usd, 752.5, 1e-9);
        let m = msgs();
        assert!(has(&m, "[CAP] ABC start -> 875 (weight 35%, deployable 500: ENTROPY 550 / RH 550, 5x)"), "{m:?}");
        assert!(has(&m, "[CAP] ABC 875 -> 752 (weight 35%, deployable 430: ENTROPY 550 / RH 480, 5x)"), "{m:?}");
        // < 5% move: no new line
        t.eng.st.borrow_mut().v[1].equity = Some(482.0);
        t.eng.update_caps(now()).unwrap();
        assert!(msgs().is_empty());
    })
}

#[test]
fn test_dynamic_cap_close_only_when_equity_stale_or_symbol_missing() {
    run(|| async {
        let t = dyn_engine(W1);
        set_book(&t.eb(), 99.99, 100.01, 50.0);
        t.set_pos(3.0, -3.0);
        t.eng.st.borrow_mut().eq_ok_ts[1] = now() - 1000.0;
        msgs();
        t.eng.update_caps(now()).unwrap();
        approx(t.eng.st.borrow().v[0].cap_usd, 300.0, 1e-6);
        approx(t.eng.st.borrow().v[1].cap_usd, 300.0, 1e-6);
        t.eng.update_caps(now()).unwrap(); // logged once per episode
        assert_eq!(msgs(), vec!["[CAP] ABC close-only: equity stale (cap 300)".to_string()]);
        let t2 = dyn_engine("weights:\n  OTHER: 1.0\n");
        t2.eng.update_caps(now()).unwrap();
        approx(t2.eng.st.borrow().v[0].cap_usd, 0.0, 0.0);
        assert!(has(&msgs(), "[CAP] ABC start -> 0 (weight 0%, deployable 500: ENTROPY 550 / RH 550, 5x)"));
        // unreadable weights file -> close-only with the other reason
        let t3 = dyn_engine(W1);
        std::fs::remove_file(&t3.eng.paths.weights_file).unwrap();
        t3.eng.update_caps(now()).unwrap();
        assert!(has(&msgs(), "[CAP] ABC close-only: weights file unreadable (cap 0)"));
    })
}

#[test]
fn test_risk_gate_subtracts_other_bots_claims() {
    run(|| async {
        let t = dyn_engine(W1);
        t.eng.update_caps(now()).unwrap();
        set_free(&t, 1, 160.0);
        assert!(t.run_scan().is_some());
        entropy_arb_rs::sizing::claim(&t.eng.paths.ledger.claim_path, "OTHERBOT", "hedge", 40.0, None, 10.0).unwrap();
        t.disarm();
        msgs();
        assert!(t.run_scan().is_none());
        assert!(has(&msgs(), "sell_entropy blocked by risk gate: RH free $160 - claimed $40 - margin $100 < reserve $50"));
    })
}

fn order_engine(free_e: f64, free_h: f64, frac: f64, capfrac: f64) -> T {
    let t = dyn_engine(W1);
    {
        let mut c = t.eng.cfg.borrow_mut();
        c.order_margin_frac = frac;
        c.order_cap_frac = capfrac;
        c.max_order_notional = 60.0;
    }
    set_free(&t, 0, free_e);
    set_free(&t, 1, free_h);
    t.eng.update_caps(now()).unwrap();
    t
}

#[test]
fn test_order_size_shrinks_with_free_margin_and_caps_at_cap_fraction() {
    run(|| async {
        let t = order_engine(240.0, 240.0, 0.25, 0.2);
        msgs();
        approx(t.eng.order_notional(H, E, now()), 60.0, 1e-9);
        t.eng.cfg.borrow_mut().max_order_notional = 500.0;
        approx(t.eng.order_notional(H, E, now()), 175.0, 1e-9);
        set_free(&t, 1, 100.0);
        approx(t.eng.order_notional(H, E, now()), 62.5, 1e-9);
        set_free(&t, 1, 55.0);
        approx(t.eng.order_notional(H, E, now()), 0.0, 0.0);
        let m = msgs();
        assert!(has(&m, "[ORDER] ABC opening slice $60 (free after buffers ENTROPY 220 / RH 190, ceiling 60)"), "{m:?}");
        assert!(has(&m, "[ORDER] ABC opening slice $175 (free after buffers ENTROPY 220 / RH 190, ceiling 175)"), "{m:?}");
        assert!(has(&m, "[ORDER] ABC opening slice $62 (free after buffers ENTROPY 220 / RH 50, ceiling 175)"), "{m:?}");
        assert!(has(&m, "ABC: free margin too low for an opening slice (ENTROPY 220 / RH 5 after buffers)"), "{m:?}");
        t.disarm();
        assert!(t.run_scan().is_none());
    })
}

#[test]
fn test_order_size_ignores_margin_for_closing_slices_and_without_data() {
    run(|| async {
        let t = order_engine(240.0, 55.0, 0.25, 0.2);
        t.set_pos(2.0, -2.0);
        approx(t.eng.order_notional(H, E, now()), 60.0, 0.0);
        t.set_pos(0.0, 0.0);
        t.eng.st.borrow_mut().v[1].margin = None;
        approx(t.eng.order_notional(H, E, now()), 60.0, 0.0);
    })
}

#[test]
fn test_scan_uses_the_dynamic_order_size() {
    run(|| async {
        let t = order_engine(240.0, 100.0, 0.25, 0.2);
        t.eng.cfg.borrow_mut().max_order_notional = 500.0;
        let (_, _, p) = t.run_scan().expect("fires");
        approx(p.qty, 0.6249, 1e-12);
        approx(p.buy_notional, 62.496249, 1e-9);
        approx(p.sell_notional, 62.577486, 1e-9);
    })
}

#[test]
fn test_order_size_works_with_fixed_caps() {
    run(|| async {
        let t = risk_engine(|rc| {
            rc.reserve_usd = 20.0;
            rc.hedge_reserve_usd = 20.0;
        });
        {
            let mut c = t.eng.cfg.borrow_mut();
            c.dynamic_caps = false;
            c.order_margin_frac = 0.25;
            c.order_cap_frac = 0.2;
            c.max_order_notional = 500.0;
        }
        t.eng.st.borrow_mut().v[0].cap_usd = 931.0;
        t.eng.st.borrow_mut().v[1].cap_usd = 931.0;
        set_free(&t, 0, 240.0);
        set_free(&t, 1, 240.0);
        msgs();
        approx(t.eng.order_notional(H, E, now()), 186.2, 1e-9);
        assert!(has(&msgs(), "[ORDER] ABC opening slice $186 (free after buffers ENTROPY 220 / RH 220, ceiling 186)"));
        set_free(&t, 1, 60.0);
        approx(t.eng.order_notional(H, E, now()), 50.0, 1e-9);
        assert!(t.eng.ledger_on());
        entropy_arb_rs::sizing::claim(&t.eng.paths.ledger.claim_path, "OTHERBOT", "hedge", 20.0, None, 10.0).unwrap();
        approx(t.eng.order_notional(H, E, now()), 25.0, 1e-9);
    })
}

fn edge_engine(full: f64, lo: f64) -> T {
    let t = make_engine_with(0.0, 4.0, 4.0, 0.0, |c| {
        c.edge_scale_full_bps = full;
        c.edge_scale_min_frac = lo;
        c.max_order_notional = 1000.0;
    });
    set_book(&t.hb(), 99.99, 100.00, 50.0);
    t
}

#[test]
fn test_edge_scaled_size_small_at_threshold_full_far_beyond() {
    run(|| async {
        let t = edge_engine(4.0, 0.3);
        set_book(&t.eb(), 100.045, 100.06, 50.0);
        let (_, _, p) = t.run_scan().expect("fires");
        approx(p.qty, 3.875, 1e-9);
        approx(p.buy_notional, 387.5, 1e-9);
        let t2 = edge_engine(4.0, 0.3);
        set_book(&t2.eb(), 100.12, 100.13, 50.0);
        let (_, _, p2) = t2.run_scan().expect("fires");
        approx(p2.qty, 10.0, 1e-9);
        approx(p2.buy_notional, 1000.0, 1e-9);
    })
}

#[test]
fn test_edge_scaled_size_off_and_closing_slices_unchanged() {
    run(|| async {
        let t = edge_engine(0.0, 0.3);
        set_book(&t.eb(), 100.045, 100.06, 50.0);
        approx(t.run_scan().expect("fires").2.qty, 10.0, 1e-9);
        let t2 = edge_engine(4.0, 0.3);
        t2.set_pos(20.0, -20.0);
        set_book(&t2.eb(), 100.045, 100.06, 50.0);
        approx(t2.run_scan().expect("fires").2.qty, 10.0, 1e-9);
    })
}

#[test]
fn test_edge_scaled_size_never_below_exchange_minimum() {
    run(|| async {
        let t = edge_engine(4.0, 0.0);
        t.eng.cfg.borrow_mut().max_order_notional = 20.0;
        set_book(&t.eb(), 100.041, 100.06, 50.0);
        let (_, _, p) = t.run_scan().expect("fires");
        approx(p.qty, 0.105, 1e-9);
        approx(p.buy_notional, 10.5, 1e-9);
    })
}

#[test]
fn test_dynamic_cap_is_clamped_to_the_hard_limit() {
    run(|| async {
        let t = make_engine(5.0, 4.0, 3.0);
        {
            let mut c = t.eng.cfg.borrow_mut();
            c.dynamic_caps = true;
            c.hard_cap_usd = 1000.0;
        }
        std::fs::write(&t.eng.paths.weights_file, "buffer_hl: 0\nbuffer_lighter: 0\nweights:\n  ABC: 1.0\n").unwrap();
        {
            let mut st = t.eng.st.borrow_mut();
            st.v[0].equity = Some(5000.0);
            st.v[1].equity = Some(5000.0);
            st.eq_ok_ts = [now(), now()];
        }
        msgs();
        t.eng.update_caps(now()).unwrap();
        assert_eq!(t.eng.st.borrow().v[0].cap_usd, 1000.0);
        assert_eq!(t.eng.st.borrow().v[1].cap_usd, 1000.0);
        t.eng.update_caps(now()).unwrap(); // never logged twice
        let m = msgs();
        assert_eq!(m.iter().filter(|x| x.starts_with("[LIMITS]")).count(), 1, "{m:?}");
        assert!(has(&m, "[LIMITS] dynamic cap 15000 clamped to the hard limit 1000"), "{m:?}");
    })
}

// =============================================================================================
// §2.6.5 Risk gate
// =============================================================================================

#[test]
fn test_risk_gate_off_by_default_keeps_scan_result() {
    run(|| async {
        let t = make_engine(0.0, 1.0, 1.0);
        std_books(&t);
        assert!(!t.eng.cfg.borrow().risk.enabled);
        assert!(t.run_scan().is_some());
    })
}

#[test]
fn test_risk_gate_passes_fresh_leg_above_threshold() {
    run(|| async {
        let t = risk_engine(|rc| {
            rc.min_open_distance = 0.07;
            rc.topup_distance = 0.05;
            rc.hard_distance = 0.03;
        });
        assert!(t.run_scan().is_some());
    })
}

#[test]
fn test_risk_gate_blocks_when_projected_distance_low() {
    run(|| async {
        let t = risk_engine(|rc| {
            rc.min_open_distance = 0.095;
            rc.topup_distance = 0.05;
            rc.hard_distance = 0.03;
            rc.topup_target_distance = 0.10;
        });
        msgs();
        assert!(t.run_scan().is_none());
        assert!(has(&msgs(), "sell_entropy blocked by risk gate: RH liq distance after open 9.1% < 10%"));
    })
}

#[test]
fn test_risk_gate_blocks_when_free_after_below_reserve() {
    run(|| async {
        let t = risk_engine(|rc| rc.reserve_usd = 50.0);
        set_free(&t, 1, 55.0);
        msgs();
        assert!(t.run_scan().is_none());
        assert!(has(&msgs(), "sell_entropy blocked by risk gate: RH free $55 - claimed $0 - margin $100 < reserve $50"));
    })
}

#[test]
fn test_risk_gate_lets_reducing_slice_through() {
    run(|| async {
        let t = risk_engine(|rc| {
            rc.min_open_distance = 0.5;
            rc.topup_distance = 0.2;
            rc.hard_distance = 0.1;
            rc.topup_target_distance = 0.6;
        });
        t.set_pos(10.0, -10.0);
        assert!(t.run_scan().is_some());
    })
}

#[test]
fn test_risk_gate_stale_cache_fail_open_unless_configured() {
    run(|| async {
        let t = risk_engine(|rc| {
            rc.min_open_distance = 0.5;
            rc.topup_distance = 0.2;
            rc.hard_distance = 0.1;
            rc.topup_target_distance = 0.6;
        });
        for i in 0..2 {
            t.eng.st.borrow_mut().v[i].margin.as_mut().unwrap().ts = 0.0;
        }
        assert!(t.run_scan().is_some());
        t.eng.cfg.borrow_mut().risk.gate_fail_closed = true;
        msgs();
        assert!(t.run_scan().is_none());
        assert!(has(&msgs(), "sell_entropy blocked by risk gate: RH margin data stale"));
    })
}

#[test]
fn test_hedge_reserve_applies_to_the_hedge_venue_only() {
    run(|| async {
        let rc = |rc: &mut RiskConf| {
            rc.reserve_usd = 20.0;
            rc.hedge_reserve_usd = 50.0;
        };
        let t = risk_engine(rc);
        set_free(&t, 1, 140.0);
        msgs();
        assert!(t.run_scan().is_none());
        assert!(has(&msgs(), "sell_entropy blocked by risk gate: RH free $140 - claimed $0 - margin $100 < reserve $50"));
        let t2 = risk_engine(rc);
        set_free(&t2, 0, 140.0);
        assert!(t2.run_scan().is_some());
    })
}

// =============================================================================================
// §2.6.6 No-loss lots and take-profit
// =============================================================================================

fn nl_engine(midline: f64, upper: f64, lower: f64) -> T {
    make_engine_with(midline, upper, lower, 0.0, |c| {
        c.no_loss_exit = true;
        c.exit_min_edge_bps = 0.5;
    })
}

#[test]
fn test_no_loss_blocks_a_losing_close_and_allows_a_profitable_one() {
    run(|| async {
        let t = nl_engine(-14.0, 2.0, 2.0);
        set_book(&t.eb(), 99.90, 99.92, 50.0);
        set_book(&t.hb(), 99.98, 100.00, 50.0);
        t.set_pos(1.0, -1.0);
        t.set_lots(vec![lot(1.0, -20.0)], 1);
        let (buy, sell, p) = t.run_scan().expect("fires");
        assert_eq!((buy, sell), (H, E));
        approx(p.qty, 1.0, 1e-12);
        approx(p.buy_limit, 100.0, 1e-12);
        approx(p.sell_limit, 99.9, 1e-12);
        approx(p.exp_edge_usd(), -0.1, 1e-9);
        let t2 = nl_engine(-14.0, 2.0, 2.0);
        set_book(&t2.eb(), 99.90, 99.92, 50.0);
        set_book(&t2.hb(), 99.98, 100.00, 50.0);
        t2.set_pos(1.0, -1.0);
        t2.set_lots(vec![lot(1.0, -5.0)], 1);
        msgs();
        assert!(t2.run_scan().is_none());
        assert!(has(&msgs(), "sell_entropy blocked by no-loss rule: exit -10.0 bps at plan, best lot entry -5.0 bps, need +0.5 (1 lots)"));
    })
}

#[test]
fn test_no_loss_closes_only_the_profitable_lots() {
    run(|| async {
        let t = nl_engine(-14.0, 2.0, 2.0);
        set_book(&t.eb(), 99.90, 99.92, 50.0);
        set_book(&t.hb(), 99.98, 100.00, 50.0);
        t.set_pos(1.0, -1.0);
        t.set_lots(vec![lot(0.3, -25.0), lot(0.7, -2.0)], 1);
        let (_, _, p) = t.run_scan().expect("fires");
        approx(p.qty, 0.3, 1e-12);
        approx(p.buy_notional, 30.0, 1e-9);
        approx(p.sell_notional, 29.97, 1e-9);
    })
}

#[test]
fn test_no_loss_does_not_touch_opening_slices() {
    run(|| async {
        let t = nl_engine(0.0, 1.0, 1.0);
        std_books(&t);
        let best = t.run_scan();
        let (_, _, p) = best.clone().expect("fires");
        assert_eq!(best.unwrap().1, E);
        approx(p.qty, 4.9995, 1e-12);
    })
}

#[test]
fn test_no_loss_short_side() {
    run(|| async {
        let t = nl_engine(14.0, 2.0, 2.0);
        set_book(&t.eb(), 100.06, 100.08, 50.0);
        set_book(&t.hb(), 100.00, 100.02, 50.0);
        t.set_pos(-1.0, 1.0);
        t.set_lots(vec![lot(1.0, 20.0)], -1);
        let (buy, sell, p) = t.run_scan().expect("fires");
        assert_eq!((buy, sell), (E, H));
        approx(p.qty, 1.0, 1e-12);
        approx(p.buy_limit, 100.08, 1e-12);
        approx(p.sell_limit, 100.0, 1e-12);
        t.set_lots(vec![lot(1.0, 5.0)], -1);
        t.disarm();
        msgs();
        assert!(t.run_scan().is_none());
        assert!(has(&msgs(), "buy_entropy blocked by no-loss rule: exit +8.0 bps at plan, best lot entry +5.0 bps, need +0.5 (1 lots)"));
    })
}

#[test]
fn test_lots_fill_and_sync() {
    run(|| async {
        let t = nl_engine(0.0, 1.0, 1.0);
        set_book(&t.eb(), 99.99, 100.01, 50.0);
        set_book(&t.hb(), 99.99, 100.01, 50.0);
        t.eng.lots_fill(1, 0.5, -10.0, 0.0, None);
        t.eng.lots_fill(1, 0.5, -30.0, 0.5, None);
        assert_eq!(t.eng.st.borrow().lots_side, 1);
        approx(t.eng.lots_total(), 1.0, 1e-12);
        assert_eq!(t.eng.st.borrow().lots[0], Lot { qty: 0.5, prem: -10.0, h: LotH::Null });
        t.eng.lots_fill(-1, 0.4, -5.0, 1.0, None);
        let mut prems: Vec<f64> = t.eng.st.borrow().lots.iter().map(|l| l.prem).collect();
        prems.sort_by(|a, b| a.partial_cmp(b).unwrap());
        assert_eq!(prems, vec![-30.0, -10.0]);
        approx(t.eng.lots_total(), 0.6, 1e-12);
        t.set_pos(0.6, -0.6);
        t.eng.lots_sync();
        approx(t.eng.lots_total(), 0.6, 1e-12);
        t.set_pos(0.8, -0.8); // one-leg completed on the hedge: +0.2
        msgs();
        t.eng.lots_sync();
        approx(t.eng.lots_total(), 0.8, 1e-12);
        let added = *t.eng.st.borrow().lots.last().unwrap();
        approx(added.prem, (100.01 / 99.99 - 1.0) * 1e4, 1e-12);
        assert_eq!(added.h, LotH::Px(99.99));
        assert!(has(&msgs(), "[LOTS] +0.2 at the executable premium +2.00 bps (position changed outside a matched fill)"));
        // hold: no-op
        t.eng.st.borrow_mut().lots_hold = true;
        t.set_pos(0.0, 0.0);
        t.eng.lots_sync();
        approx(t.eng.lots_total(), 0.8, 1e-12);
        t.eng.st.borrow_mut().lots_hold = false;
        t.eng.lots_sync();
        assert!(t.eng.st.borrow().lots.is_empty());
        assert_eq!(t.eng.st.borrow().lots_side, 0);
        // saved file reflects the last state
        let text = std::fs::read_to_string(&t.eng.paths.lots_write).unwrap();
        assert!(text.starts_with("{\"side\": 0, \"lots\": [], \"ts\": "), "{text}");
    })
}

#[test]
fn test_no_loss_lets_dust_through() {
    run(|| async {
        let t = nl_engine(0.0, 1.0, 1.0);
        std_books(&t);
        t.set_pos(0.001, -0.001);
        t.set_lots(vec![lot(0.001, 50.0)], 1);
        let (_, sell, p) = t.run_scan().expect("fires");
        assert_eq!(sell, E);
        approx(p.qty, 4.9995, 1e-12);
    })
}

/// test_engine_review.py `nl_engine` (review:242-264): one lot of 1.0 at p1 (hedge h1), hedge moved.
fn review_nl(side: i64, p1: f64, h1: f64, mv: f64, dprem: f64, slip_e: f64, slip_h: f64) -> (T, VenueId, VenueId, ArbPlan) {
    let t = make_engine_with(0.0, 1.0, 1.0, 0.0, |c| {
        c.no_loss_exit = true;
        c.exit_min_edge_bps = 0.5;
        c.leg_slippage_bps = slip_e;
        c.hedge_leg_slippage_bps = slip_h;
        c.inventory_scale_bps = 0.0;
    });
    t.e.fee.set(0.9);
    t.h.fee.set(0.0);
    let h2 = h1 * (1.0 + mv);
    let p2 = p1 + side as f64 * dprem;
    let e2 = h2 * (1.0 + p2 / 1e4);
    let (es, hs) = (fmt_f(e2, 6), fmt_f(h2, 6));
    set_book_s(&t.eb(), &es, &es, "100");
    set_book_s(&t.hb(), &hs, &hs, "100");
    t.set_pos(side as f64, -side as f64);
    t.set_lots(vec![lot3(1.0, p1, h1)], side);
    let (buy, sell) = if side > 0 { (H, E) } else { (E, H) };
    let p = PlanParams {
        threshold_bps: -1e4,
        buy_fee_bps: t.eng.v(buy).fee_bps(),
        sell_fee_bps: t.eng.v(sell).fee_bps(),
        take_fraction: 1.0,
        cap_notional: h2,
        min_base: 1e-4,
        min_notional: 10.0,
        size_step: 1e-4,
    };
    let plan = {
        let bb = t.eng.v(buy).book();
        let sb = t.eng.v(sell).book();
        let r = plan_arb(&bb.borrow(), &sb.borrow(), &p).0.expect("plan");
        r
    };
    (t, buy, sell, plan)
}

#[test]
fn test_no_loss_sees_the_hedge_price_move() {
    run(|| async {
        let (t, b, s, p) = review_nl(1, -450.0, 1700.0, 0.02, 2.31, 0.0, 0.0);
        msgs();
        assert!(t.eng.no_loss_cap(b, s, p, Direction::SellEntropy, false).is_none());
        // the Python test passes dkey "x"; the Rust dkey is typed, so compare the tail
        assert!(msgs().iter().any(|m| m.ends_with("blocked by no-loss rule: exit -447.7 bps at plan, best lot entry -441.2 bps, need +0.5 (1 lots)")));
        let (t, b, s, p) = review_nl(1, -450.0, 1700.0, -0.02, 2.31, 0.0, 0.0);
        let c = t.eng.no_loss_cap(b, s, p, Direction::SellEntropy, false).expect("allowed");
        approx(c.qty, 1.0, 1e-12);
        approx(c.buy_limit, 1666.0, 1e-9);
        approx(c.sell_limit, 1591.414846, 1e-9);
        let (t, b, s, p) = review_nl(-1, -207.0, 2000.0, -0.03, 2.31, 0.0, 0.0);
        tokio::time::advance(std::time::Duration::from_secs(3)).await; // skiplog throttle
        msgs();
        assert!(t.eng.no_loss_cap(b, s, p, Direction::BuyEntropy, false).is_none());
        assert!(msgs().iter().any(|m| m.ends_with("exit -209.3 bps at plan, best lot entry -213.4 bps, need +0.5 (1 lots)")));
    })
}

#[test]
fn test_no_loss_without_a_stored_hedge_price_uses_the_premium_difference() {
    run(|| async {
        let (t, b, s, p) = review_nl(1, -450.0, 1700.0, 0.02, 2.31, 0.0, 0.0);
        t.set_lots(vec![lot(1.0, -450.0)], 1);
        assert!(t.eng.no_loss_cap(b, s, p, Direction::SellEntropy, false).is_some());
    })
}

/// Worst per-lot profit (bps, the engine's own formula) closing `lots` at `e_px` / `h_px`
/// (test_engine_review.py `_pnl_at`).
fn pnl_at(t: &T, lots: &[Lot], e_px: f64, h_px: f64) -> f64 {
    let exit = (e_px / h_px - 1.0) * 1e4;
    lots.iter().map(|l| t.eng.lot_profit_bps(l.prem, exit, l.h.get(), Some(h_px))).fold(f64::INFINITY, f64::min)
}

/// (Entropy px, hedge px) of a close filled at both `bounds` (test_engine_review.py `_close_prices`).
fn close_prices(buy: VenueId, bounds: (f64, f64)) -> (f64, f64) {
    if buy == E {
        bounds
    } else {
        (bounds.1, bounds.0)
    }
}

/// test_engine_review.py test_no_loss_close_is_decided_at_plan_and_bounded_at_the_no_loss_price: a long lot
/// at -20 closing at -10 makes +10 at plan (-1.8 fees). Judged at the full 2 + 8 bp bounds (the old rule)
/// it was refused. Now it is allowed and the send bounds are shrunk
/// so that fills at both of them still make >= 0.5 bps; a wide profit keeps the normal bounds.
#[test]
fn test_no_loss_close_is_decided_at_plan_and_bounded_at_the_no_loss_price() {
    run(|| async {
        let (t, b, s, p) = review_nl(1, -20.0, 100.0, 0.0, 10.0, 2.0, 8.0);
        assert!(t.eng.no_loss_cap(b, s, p.clone(), Direction::SellEntropy, false).is_some());
        let rb = t.eng.reduce_bounds(b, s, &p, None).expect("bounds");
        let normal = t.eng.leg_bounds(b, s, &p);
        let lots = t.eng.st.borrow().lots.clone();
        let (e, h) = close_prices(b, rb);
        assert!(pnl_at(&t, &lots, e, h) >= 0.5 - 1e-6);
        let (ne, nh) = close_prices(b, normal);
        assert!(pnl_at(&t, &lots, ne, nh) < 0.5); // the full bounds would lose
        assert!(rb.0 <= normal.0 + 1e-12 && rb.1 >= normal.1 - 1e-12); // only ever tighter
        let (t, b, s, p) = review_nl(1, -20.0, 100.0, 0.0, 10.0, 2.0, 2.0);
        assert_eq!(t.eng.reduce_bounds(b, s, &p, None), Some(t.eng.leg_bounds(b, s, &p)));
    })
}

/// test_engine_review.py test_band_edge_close_of_a_tight_stock_is_allowed_again: JKL-like short lot at
/// -3.2, plan exit -4.2 (band +-1): +1.0 - 0.2 fees passes at plan and gets bounds that keep 0.5; a close
/// that loses at plan is still refused.
#[test]
fn test_band_edge_close_of_a_tight_stock_is_allowed_again() {
    run(|| async {
        let (t, b, s, p) = review_nl(-1, -3.2, 170.0, 0.0, 1.0, 2.0, 8.0);
        t.e.fee.set(0.1);
        assert!(t.eng.no_loss_cap(b, s, p.clone(), Direction::BuyEntropy, false).is_some());
        let rb = t.eng.reduce_bounds(b, s, &p, None).expect("bounds");
        let lots = t.eng.st.borrow().lots.clone();
        let (e, h) = close_prices(b, rb);
        assert!(pnl_at(&t, &lots, e, h) >= 0.5 - 1e-6);
        let (t, b, s, p) = review_nl(-1, -3.2, 170.0, 0.0, 0.5, 2.0, 8.0);
        t.e.fee.set(0.1);
        assert!(t.eng.no_loss_cap(b, s, p.clone(), Direction::BuyEntropy, false).is_none());
        assert_eq!(t.eng.reduce_bounds(b, s, &p, None), None);
    })
}

/// test_engine_review.py test_take_profit_send_bounds_keep_the_take_profit: a long lot at -20 closing at
/// -10 makes +9.8 at plan (fees 0.1 + 0). With 2 + 4 bp slippage the normal bounds keep only +3.8: enough
/// for no-loss, not for a take-profit of 8.
#[test]
fn test_take_profit_send_bounds_keep_the_take_profit() {
    run(|| async {
        let (t, b, s, p) = review_nl(1, -20.0, 100.0, 0.0, 10.0, 2.0, 4.0);
        t.e.fee.set(0.1);
        assert_eq!(t.eng.reduce_bounds(b, s, &p, None), Some(t.eng.leg_bounds(b, s, &p)));
        let rb = t.eng.reduce_bounds(b, s, &p, Some(8.0)).expect("bounds");
        let lots = t.eng.st.borrow().lots.clone();
        let (e, h) = close_prices(b, rb);
        assert!(pnl_at(&t, &lots, e, h) >= 8.0 - 1e-6);
        assert_eq!(t.eng.reduce_bounds(b, s, &p, Some(10.0)), None); // not even the plan makes +10
    })
}

#[test]
fn test_no_loss_cap_never_exceeds_the_allowed_lots() {
    run(|| async {
        let (t, b, s, p) = review_nl(1, -450.0, 1700.0, -0.02, 2.31, 0.0, 0.0);
        t.set_lots(vec![lot3(0.3, -450.0, 1700.0), lot3(0.7, -440.0, 1700.0)], 1);
        let c = t.eng.no_loss_cap(b, s, p, Direction::SellEntropy, false).expect("capped");
        approx(c.qty, 0.3, 1e-12);
        approx(c.buy_notional, 499.8, 1e-9);
    })
}

#[test]
fn test_lots_keep_the_hedge_entry_price_across_a_restart() {
    run(|| async {
        let t = nl_engine(0.0, 1.0, 1.0);
        t.eng.lots_fill(1, 2.0, -20.0, 0.0, Some(100.5));
        t.set_pos(2.0, 0.0);
        t.eng.lots_save();
        // a new engine on the same files
        let dir = t.dir.clone();
        let mk = || {
            let mut cfg = make_cfg(0.0, 1.0, 1.0, 0.0, &dir);
            cfg.no_loss_exit = true;
            let paths = PathPlan::for_mode(RunMode::Live, &cfg, &dir, &dir.join("x")).unwrap();
            let e = Stub::new(E, "ENTROPY");
            let h = Stub::new(H, "RH");
            let eng = Engine::new(cfg, RunMode::Live, paths, e as Rc<dyn Venue>, h as Rc<dyn Venue>).unwrap();
            {
                let mut st = eng.st.borrow_mut();
                st.step = 1e-4;
                st.min_base = 1e-4;
                st.min_notional = 10.0;
                st.v[0].position = 2.0;
            }
            eng
        };
        let e2 = mk();
        e2.lots_init().await;
        assert_eq!(e2.st.borrow().lots, vec![lot3(2.0, -20.0, 100.5)]);
        // legacy file without the hedge price still loads (entry read fails on the stub)
        std::fs::write(&t.eng.paths.lots_write, "{\"side\": 1, \"lots\": [[2.0, -20.0]]}").unwrap();
        let e3 = mk();
        msgs();
        e3.lots_init().await;
        assert_eq!(e3.st.borrow().lots, vec![lot(2.0, -20.0)]);
        let m = msgs();
        assert!(has(&m, "[LOTS] entry price read failed on RH: AttributeError(\"'StubVenue' object has no attribute 'kind'\")"), "{m:?}");
        assert!(has(&m, "[LOTS] 1 legacy lot(s) without a hedge entry price (entry read failed): premium-difference fallback"), "{m:?}");
        e3.lots_take(0.5, None);
        assert_eq!(e3.st.borrow().lots, vec![lot(1.5, -20.0)]);
    })
}

#[test]
fn test_legacy_lots_get_the_hedge_entry_price_on_load() {
    run(|| async {
        let t = nl_engine(0.0, 1.0, 1.0);
        t.set_pos(-3.0, 0.0);
        *t.h.entry.borrow_mut() = Ok(Some(2.10));
        *t.e.entry.borrow_mut() = Ok(None);
        std::fs::write(&t.eng.paths.lots_read, "{\"side\": -1, \"lots\": [[2.0, 19.3], [1.0, 25.0, 2.05]]}").unwrap();
        msgs();
        t.eng.lots_init().await;
        assert_eq!(t.eng.st.borrow().lots, vec![lot3(2.0, 19.3, 2.10), lot3(1.0, 25.0, 2.05)]);
        let saved = std::fs::read_to_string(&t.eng.paths.lots_write).unwrap();
        assert!(saved.starts_with("{\"side\": -1, \"lots\": [[2.0, 19.3, 2.1], [1.0, 25.0, 2.05]], \"ts\": "), "{saved}");
        let m = msgs();
        assert!(has(&m, "[LOTS] 1 legacy lot(s) had no hedge entry price: using the hedge's average entry 2.1"), "{m:?}");
        assert!(has(&m, &format!("[LOTS] loaded 2 lots (3) from {}", t.eng.paths.lots_read.display())), "{m:?}");
    })
}

#[test]
fn test_lots_init_fallbacks() {
    run(|| async {
        // flat, no file: saved {"side": 0, "lots": []}
        let t = nl_engine(0.0, 1.0, 1.0);
        t.eng.lots_init().await;
        assert!(std::fs::read_to_string(&t.eng.paths.lots_write).unwrap().starts_with("{\"side\": 0, \"lots\": [], \"ts\": "));
        // mismatching file -> seeded from the exchanges' entry prices
        let t = nl_engine(0.0, 1.0, 1.0);
        t.set_pos(4.0, -4.0);
        std::fs::write(&t.eng.paths.lots_read, "{\"side\": 1, \"lots\": [[1.0, -5.0, 100.0]]}").unwrap();
        *t.e.entry.borrow_mut() = Ok(Some(99.0));
        *t.h.entry.borrow_mut() = Ok(Some(100.0));
        msgs();
        t.eng.lots_init().await;
        let l = t.eng.st.borrow().lots.clone();
        assert_eq!(l.len(), 1);
        approx(l[0].qty, 4.0, 0.0);
        approx(l[0].prem, (99.0 / 100.0 - 1.0) * 1e4, 1e-12);
        assert!(has(&msgs(), "[LOTS] seeded one lot 4 at the exchanges' entry premium -100.00 bps (entry 99 / 100)"));
        // corrupt file -> unreadable warning, then no entry prices
        let t = nl_engine(0.0, 1.0, 1.0);
        t.set_pos(-2.5, 2.5);
        std::fs::write(&t.eng.paths.lots_read, "{not json").unwrap();
        msgs();
        t.eng.lots_init().await;
        let m = msgs();
        assert!(m.iter().any(|x| x.starts_with(&format!("[LOTS] {} unreadable: JSONDecodeError(", t.eng.paths.lots_read.display()))), "{m:?}");
        assert!(has(&m, "[LOTS] no entry prices: position -2.5 will be lotted at the first live premium"), "{m:?}");
        assert_eq!(t.eng.st.borrow().lots_side, -1);
    })
}

fn tp_engine(tp_bps: f64, lot_entry: f64, prem_now: f64, h1: f64) -> T {
    let t = make_engine_with(lot_entry, 20.0, 20.0, 0.0, |c| {
        c.no_loss_exit = true;
        c.exit_min_edge_bps = 0.5;
        c.take_profit_bps = tp_bps;
        c.leg_slippage_bps = 0.0;
        c.hedge_leg_slippage_bps = 0.0;
        c.inventory_scale_bps = 0.0;
    });
    let h2 = h1;
    let e2 = h2 * (1.0 + prem_now / 1e4);
    set_book_s(&t.eb(), &fmt_f(e2, 6), &fmt_f(e2 * (1.0 + 1e-6), 6), "100");
    set_book_s(&t.hb(), &fmt_f(h2, 6), &fmt_f(h2 * (1.0 + 1e-6), 6), "100");
    t.set_pos(2.0, -2.0);
    t.set_lots(vec![lot3(1.0, lot_entry, h1), lot3(1.0, lot_entry + 30.0, h1)], 1);
    t
}

#[test]
fn test_take_profit_closes_a_lot_inside_the_band() {
    run(|| async {
        let t = tp_engine(10.0, -40.0, -25.0, 100.0);
        msgs();
        let (buy, sell, p) = t.run_scan().expect("fires");
        assert_eq!((buy, sell), (H, E));
        approx(p.qty, 1.0, 1e-6);
        approx(p.sell_limit, 99.75, 1e-9);
        approx(p.buy_limit, 100.0001, 1e-9);
        // `_scan_need`: the send bounds keep max(exit_min_edge, take_profit); `[TP]` is logged once sent
        assert_eq!(t.eng.st.borrow().scan_need[Direction::SellEntropy.idx()], Some(10.0));
        assert!(!msgs().iter().any(|m| m.contains("[TP]")));
    })
}

#[test]
fn test_take_profit_off_or_not_enough_profit_keeps_waiting() {
    run(|| async {
        assert!(tp_engine(0.0, -40.0, -25.0, 100.0).run_scan().is_none());
        assert!(tp_engine(10.0, -40.0, -32.0, 100.0).run_scan().is_none());
        assert!(tp_engine(10.0, -40.0, -45.0, 100.0).run_scan().is_none());
    })
}

/// thresholds.take_profit_margin_bps (engine.py:789): the take-profit picks lots at tp + margin. The lot
/// at -40 makes 15 bps at -25: tp 10 + margin 4 fires, tp 10 + margin 6 keeps waiting.
#[test]
fn test_take_profit_margin_raises_the_lot_pick() {
    run(|| async {
        let t = tp_engine(10.0, -40.0, -25.0, 100.0);
        t.eng.cfg.borrow_mut().take_profit_margin_bps = 4.0;
        msgs();
        let (_, _, p) = t.run_scan().expect("fires");
        approx(p.qty, 1.0, 1e-6);
        assert_eq!(t.eng.st.borrow().scan_need[Direction::SellEntropy.idx()], Some(10.0));
        let t = tp_engine(10.0, -40.0, -25.0, 100.0);
        t.eng.cfg.borrow_mut().take_profit_margin_bps = 6.0;
        assert!(t.run_scan().is_none());
    })
}

/// engine.py:789: the margin is judged at the PLAN prices, the send bounds keep take_profit_bps. Slippage
/// 2 + 2 bps, tp 10, margin 1: the lot at -40 makes 14.5 bps at plan (-25.5), so it fires; with margin 6 at
/// -25 (15 at plan < 16) it waits.
#[test]
fn test_take_profit_margin_is_judged_at_plan_not_at_the_bounds() {
    run(|| async {
        let t = tp_engine(10.0, -40.0, -25.5, 100.0);
        {
            let mut c = t.eng.cfg.borrow_mut();
            c.leg_slippage_bps = 2.0;
            c.hedge_leg_slippage_bps = 2.0;
            c.take_profit_margin_bps = 1.0;
        }
        let (_, _, p) = t.run_scan().expect("fires");
        approx(p.qty, 1.0, 1e-6);
        let t = tp_engine(10.0, -40.0, -25.0, 100.0);
        {
            let mut c = t.eng.cfg.borrow_mut();
            c.leg_slippage_bps = 2.0;
            c.hedge_leg_slippage_bps = 2.0;
            c.take_profit_margin_bps = 6.0;
        }
        assert!(t.run_scan().is_none());
        // Python engine.py:784-790: -27 makes 13 at plan (>= 11) but ~9 at the full bounds: decided at plan, it
        // fires, and the send bounds are shrunk so that both fills still keep tp
        let t = tp_engine(10.0, -40.0, -27.0, 100.0);
        {
            let mut c = t.eng.cfg.borrow_mut();
            c.leg_slippage_bps = 2.0;
            c.hedge_leg_slippage_bps = 2.0;
            c.take_profit_margin_bps = 1.0;
        }
        let (b, s, p) = t.run_scan().expect("fires");
        let need = t.eng.st.borrow().scan_need[Direction::SellEntropy.idx()];
        assert_eq!(need, Some(10.0));
        let lots = t.eng.lots_closed_by(p.qty, None);
        let (ne, nh) = close_prices(b, t.eng.leg_bounds(b, s, &p));
        assert!(pnl_at(&t, &lots, ne, nh) < 10.0);
        let (e, h) = close_prices(b, t.eng.reduce_bounds(b, s, &p, need).expect("bounds"));
        assert!(pnl_at(&t, &lots, e, h) >= 10.0 - 1e-6);
    })
}

#[test]
fn test_take_profit_never_opens_and_respects_price_space() {
    run(|| async {
        let t = tp_engine(10.0, -40.0, -25.0, 100.0);
        t.set_pos(0.0, 0.0);
        t.set_lots(vec![], 0);
        assert!(t.run_scan().is_none());
        let t = tp_engine(10.0, -200.0, -185.0, 100.0);
        t.set_lots(vec![lot3(1.0, -200.0, 93.0), lot3(1.0, -170.0, 93.0)], 1);
        assert!(t.run_scan().is_none());
        let t = tp_engine(10.0, -200.0, -185.0, 100.0);
        t.set_lots(vec![lot3(1.0, -200.0, 100.0), lot3(1.0, -170.0, 100.0)], 1);
        let (_, _, p) = t.run_scan().expect("fires");
        approx(p.qty, 1.0, 1e-6);
        approx(p.sell_limit, 98.15, 1e-9);
    })
}

#[test]
fn test_take_profit_suppressed_when_the_opposite_direction_adds() {
    run(|| async {
        // test_review_B_4.py:19 (decision part): the band add buy_entropy qualifies, the TP close does not fire
        let t = make_engine_with(-20.0, 20.0, 20.0, 0.0, |c| {
            c.no_loss_exit = true;
            c.take_profit_bps = 10.0;
            c.max_order_notional = 300.0;
            c.leg_slippage_bps = 2.0;
            c.hedge_leg_slippage_bps = 8.0;
        });
        t.e.fee.set(0.9); // review_helpers.build: fees e 0.9 / h 0.0
        set_book(&t.eb(), 99.55, 99.58, 1000.0);
        set_book(&t.hb(), 100.00, 100.01, 1000.0);
        t.set_pos(3.0, -3.0);
        t.set_lots(vec![lot3(3.0, -80.0, 100.0)], 1);
        assert!(t.eng.opposite_adds(H, E, 300.0));
        let (buy, sell, p) = t.run_scan().expect("band add fires");
        assert_eq!((buy, sell), (E, H));
        approx(p.qty, 3.0126, 1e-9);
        approx(p.buy_limit, 99.58, 1e-12);
        approx(p.sell_limit, 100.0, 1e-12);
        approx(p.exp_edge_usd(), 1.238292, 1e-6);
    })
}

#[test]
fn test_lots_take_books_the_close_against_the_best_ranked_lot() {
    run(|| async {
        // test_review_B_1.py:30 bookkeeping part: short lots a [10,125,2.00], b [10,120,2.20];
        // a close of 10 at the hedge 2.10 removes b (rank side*p1*h1: -264 < -250)
        let t = nl_engine(0.0, 1.0, 1.0);
        t.set_lots(vec![lot3(10.0, 125.0, 2.00), lot3(10.0, 120.0, 2.20)], -1);
        t.eng.lots_fill(1, 10.0, 122.0, -20.0, Some(2.10));
        assert_eq!(t.eng.st.borrow().lots, vec![lot3(10.0, 125.0, 2.0)]);
        assert_eq!(t.eng.st.borrow().lots_side, -1);
        // a flip: the remainder opens a lot at this fill's premium
        t.eng.lots_fill(1, 15.0, 1.0, -10.0, Some(2.0));
        assert_eq!(t.eng.st.borrow().lots, vec![lot3(5.0, 1.0, 2.0)]);
        assert_eq!(t.eng.st.borrow().lots_side, 1);
    })
}

// =============================================================================================
// Critic new test 4 (engine-1 C1-2): reduce before the first balance poll
// =============================================================================================

#[test]
fn test_reduce_fires_before_the_first_balance_poll_and_opening_is_capped() {
    run(|| async {
        let t = nl_engine(0.0, 1.0, 1.0);
        {
            let mut st = t.eng.st.borrow_mut();
            st.v[0].cap_usd = 0.0; // "DYNAMIC CAPS": 0 until the first balance poll
            st.v[1].cap_usd = 0.0;
        }
        std_books(&t);
        // opening from flat: headroom 0
        msgs();
        assert!(t.run_scan().is_none());
        assert!(has(&msgs(), "sell_entropy blocked by position caps (headroom $0)"));
        // inherited long with a profitable lot: the sell reduces and fires
        t.set_pos(2.0, -2.0);
        t.set_lots(vec![lot3(2.0, -30.0, 100.0)], 1);
        t.disarm();
        let (buy, sell, p) = t.run_scan().expect("reducing slice");
        assert_eq!((buy, sell), (H, E));
        approx(p.qty, 2.0, 1e-12);
        assert_eq!(t.eng.inv_add_bps(H, E), 0.0);
    })
}

// =============================================================================================
// Lots file format, pair constants, request_stop
// =============================================================================================

#[test]
fn test_lots_json_round_trip_and_conversions() {
    let lots = vec![lot3(5.0, -60.0, 100.0), Lot { qty: 1.2, prem: -42.3725, h: LotH::Null }, lot(0.5, -0.0)];
    let s = lots_json(1, &lots, 1761500000.123456);
    assert_eq!(s, "{\"side\": 1, \"lots\": [[5.0, -60.0, 100.0], [1.2, -42.3725, null], [0.5, -0.0]], \"ts\": 1761500000.123456}");
    let f = parse_lots_json(&s).unwrap();
    assert_eq!(f.side, 1);
    // null hedge price is DROPPED on load (the lot becomes legacy)
    assert_eq!(f.lots, vec![lot3(5.0, -60.0, 100.0), lot(1.2, -42.3725), lot(0.5, -0.0)]);
    let f = parse_lots_json("{\"lots\": [[1, \"2.5\", 0]], \"side\": 1.9}").unwrap();
    assert_eq!(f.side, 1);
    assert_eq!(f.lots, vec![lot(1.0, 2.5)]);
    assert_eq!(parse_lots_json("{\"lots\": null}").unwrap(), entropy_arb_rs::engine::lots::LotsFile { side: 0, lots: vec![] });
    assert!(parse_lots_json("[]").is_err());
    assert!(parse_lots_json("{\"lots\": [[1]]}").is_err());
    assert!(parse_lots_json("{\"lots\": [[1, null]]}").is_err());
}

#[test]
fn test_pair_constants_and_log_line() {
    run(|| async {
        let t = make_engine(0.0, 20.0, 20.0);
        msgs();
        t.eng.set_pair_constants();
        let st = t.eng.st.borrow();
        assert_eq!(st.step, 0.0001);
        assert_eq!(st.min_base, 0.0001);
        assert_eq!(st.min_notional, 10.0);
        drop(st);
        assert!(has(&msgs(), "pair ENTROPY(ABC)-RH(ABC): midline=+0.00bps band=[-20.00, +20.00] fees=0.00+0.00 step=0.0001 min_ntl=$10"));
    })
}

#[test]
fn test_request_stop_sets_the_three_events_not_feed_stop() {
    run(|| async {
        let t = make_engine(0.0, 1.0, 1.0);
        t.eng.request_stop();
        assert!(t.eng.stop.is_set() && t.eng.update_evt.is_set() && t.eng.reconcile_evt.is_set());
        assert!(!t.eng.feed_stop.is_set());
    })
}

#[test]
fn test_schedule_poke_keeps_an_earlier_poke_and_fires() {
    run(|| async {
        let t = make_engine(0.0, 1.0, 1.0);
        t.eng.schedule_poke(0.5);
        let due = t.eng.st.borrow().poke_due.unwrap();
        t.eng.schedule_poke(0.51); // within 20 ms of the pending one: kept
        assert_eq!(t.eng.st.borrow().poke_due, Some(due));
        t.eng.schedule_poke(0.1); // earlier: replaces (the old timer still fires later)
        assert!(t.eng.st.borrow().poke_due.unwrap() < due);
        assert!(!t.eng.update_evt.is_set());
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert!(t.eng.update_evt.is_set());
        assert_eq!(t.eng.st.borrow().poke_due, None);
    })
}

// =============================================================================================
// §5.2-5.4 startup sequence (stub venues; shadow-equivalent no-op writes)
// =============================================================================================

#[test]
fn test_run_inner_startup_sequence_and_shutdown() {
    run(|| async {
        let t = make_engine_with(0.0, 20.0, 20.0, 0.0, |c| {
            c.no_loss_exit = true;
            c.dynamic_caps = true;
            c.recorder_enabled = false;
        });
        // Engine is LIVE in this harness: creds_complete() is checked -> refuse without credentials
        let eng = Rc::clone(&t.eng);
        let r = eng.run_inner().await;
        assert_eq!(
            r,
            Err(entropy_arb_rs::engine::StartupError::Runtime(
                "live trading needs credentials for both venues in .env (see .env.example); use --record-only to run without them / 实盘需要在 .env 中配置两个交易所的密钥，仅采集数据请用 --record-only".to_string()
            ))
        );
        assert!(t.eng.st.borrow().markets_ready);
        // SHADOW engine on the same stubs: full sequence, then stop
        let dir = tmpdir();
        let mut cfg = make_cfg(0.0, 20.0, 20.0, 0.0, &dir);
        cfg.no_loss_exit = true;
        cfg.dynamic_caps = true;
        cfg.recorder_enabled = false;
        let live_dir = dir.join("live");
        std::fs::create_dir_all(&live_dir).unwrap();
        let paths = PathPlan::for_mode(RunMode::Shadow, &cfg, &live_dir, &dir.join("shadow")).expect("paths");
        let e = Stub::new(E, "ENTROPY");
        let h = Stub::new(H, "RH");
        let eng = Engine::new(cfg, RunMode::Shadow, paths, e as Rc<dyn Venue>, h as Rc<dyn Venue>).unwrap();
        msgs();
        let e2 = Rc::clone(&eng);
        let task = tokio::task::spawn_local(async move { e2.run_inner().await });
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let m = msgs();
        let want = [
            "pair ENTROPY(ABC)-RH(ABC): midline=+0.00bps band=[-20.00, +20.00] fees=0.00+0.00 step=0.0001 min_ntl=$10",
            // DESIGN §12.23: the SHADOW engine prints its own banner (LIVE prints the Python one)
            "SHADOW — no real orders will be sent",
            "starting positions: ENTROPY=+0 RH=+0 (net +0)",
        ];
        let mut idx = 0;
        for w in want {
            let p = m.iter().position(|x| x == w).unwrap_or_else(|| panic!("missing {w:?} in {m:?}"));
            assert!(p >= idx, "order: {w:?} in {m:?}");
            idx = p;
        }
        assert!(!m.iter().any(|x| x.starts_with("LIVE — ")), "SHADOW must not print the LIVE banner: {m:?}");
        assert!(m.iter().any(|x| x.starts_with("DYNAMIC CAPS: max_position_usd ignored; cap = weight x min(venue equity - buffer) x leverage from ")), "{m:?}");
        assert_eq!(eng.st.borrow().v[0].cap_usd, 0.0);
        assert!(eng.telemetry.borrow().is_some());
        // flat start: the lots file is written to the SHADOW dir only
        assert!(eng.paths.lots_write.starts_with(dir.join("shadow")));
        assert!(eng.paths.lots_write.exists());
        assert!(!live_dir.join("lots-ABC.json").exists());
        eng.request_stop();
        let r = tokio::time::timeout(std::time::Duration::from_secs(60), task).await.expect("shutdown in time").expect("join");
        assert_eq!(r, Ok(()));
    })
}

// ---- live 11-02 fix: _lots_sync only while hedged (port of tests/test_lots_one_leg.py) ----

fn short_book_engine() -> T {
    let t = nl_engine(0.0, 1.0, 1.0);
    // Entropy bid 99.40 vs Lighter ask 100.01: the executable short premium is -61 bps
    set_book(&t.eb(), 99.40, 99.42, 50.0);
    set_book(&t.hb(), 99.99, 100.01, 50.0);
    t.set_pos(-1.0, 1.0);
    t.set_lots(vec![Lot { qty: 0.5, prem: 90.0, h: LotH::Px(100.0) }, Lot { qty: 0.5, prem: 140.0, h: LotH::Px(100.0) }], -1);
    t
}

fn sorted_prems(t: &T) -> Vec<f64> {
    let mut p: Vec<f64> = t.eng.st.borrow().lots.iter().map(|l| l.prem).collect();
    p.sort_by(|a, b| a.partial_cmp(b).unwrap());
    p
}

#[test]
fn test_one_leg_revert_keeps_the_real_lots() {
    run(|| async {
        let t = short_book_engine();
        t.set_pos(-1.5, 1.0); // one-leg: sold 0.5 more, Lighter leg canceled
        t.eng.lots_sync(); // status loop while the hedger reverts
        t.set_pos(-1.0, 1.0); // revert bought the 0.5 back on Entropy
        t.eng.lots_sync();
        assert_eq!(sorted_prems(&t), vec![90.0, 140.0]);
        approx(t.eng.lots_total(), 1.0, 1e-12);
    })
}

#[test]
fn test_one_leg_completed_on_the_hedge_is_lotted_once_hedged() {
    run(|| async {
        let t = short_book_engine();
        t.set_pos(-1.5, 1.0); // one-leg open: nothing lotted yet
        t.eng.lots_sync();
        approx(t.eng.lots_total(), 1.0, 1e-12);
        t.set_pos(-1.5, 1.5); // hedger completed on Lighter: a real pair now
        t.eng.lots_sync();
        approx(t.eng.lots_total(), 1.5, 1e-12);
        assert_eq!(sorted_prems(&t)[1..].to_vec(), vec![90.0, 140.0]);
    })
}

#[test]
fn test_dust_net_still_syncs() {
    run(|| async {
        let t = short_book_engine();
        t.set_pos(-1.05, 1.0); // 0.05 below the exchange minimum: never hedged
        t.eng.lots_sync();
        approx(t.eng.lots_total(), 1.05, 1e-12);
    })
}

/// 11-13 review: a restart between the Entropy fill and the hedge leaves Entropy one slice off. The lot
/// file still matches the HEDGE leg, so it is kept (reseeding from exchange average entries would replace
/// every lot's entry premium).
#[test]
fn test_lots_file_matching_the_hedge_leg_survives_a_mid_slice_restart() {
    run(|| async {
        let t = nl_engine(0.0, 1.0, 1.0);
        t.set_pos(-3.3, 3.0); // Entropy sold 0.3 more, the hedge buy never went out
        *t.h.entry.borrow_mut() = Ok(Some(2.10));
        *t.e.entry.borrow_mut() = Ok(Some(2.11));
        std::fs::write(&t.eng.paths.lots_read, "{\"side\": -1, \"lots\": [[2.0, 19.3, 2.1], [1.0, 25.0, 2.05]]}").unwrap();
        msgs();
        t.eng.lots_init().await;
        assert_eq!(t.eng.st.borrow().lots, vec![lot3(2.0, 19.3, 2.10), lot3(1.0, 25.0, 2.05)]);
        // a file that matches neither leg is still replaced
        let t2 = nl_engine(0.0, 1.0, 1.0);
        t2.set_pos(-3.3, 3.3);
        *t2.h.entry.borrow_mut() = Ok(Some(2.10));
        *t2.e.entry.borrow_mut() = Ok(Some(2.11));
        std::fs::write(&t2.eng.paths.lots_read, "{\"side\": -1, \"lots\": [[2.0, 19.3, 2.1], [1.0, 25.0, 2.05]]}").unwrap();
        t2.eng.lots_init().await;
        assert_ne!(t2.eng.st.borrow().lots, vec![lot3(2.0, 19.3, 2.10), lot3(1.0, 25.0, 2.05)]);
    })
}

#[test]
fn test_startup_fee_guard_blocks_opens_allows_closes_and_handles_errors() {
    run(|| async {
        // 1. fee_guard=auto on dex=xyz: live (9.0) > configured (0.9) -> block NEW OPENS, allow capped CLOSES
        let t = make_engine_with(0.0, 10.0, 10.0, 0.0, |c| {
            c.entropy.hl_dex = "xyz".to_string();
            c.entropy.fee_bps = 0.9;
            c.fee_guard = FeeGuardMode::Auto;
            c.max_order_notional = 100.0;
            c.min_order_notional = 10.0;
        });
        t.e.fee.set(0.9);
        *t.e.live_fee.borrow_mut() = Ok(Some(9.0));
        msgs();
        t.eng.check_startup_fee_guard().await;
        assert!(t.eng.st.borrow().fee_guard_block_opens);
        let log_lines = msgs();
        assert!(
            log_lines.iter().any(|m| m.contains("[FEE-GUARD]") && m.contains("refusing NEW OPENS")),
            "{log_lines:?}"
        );

        // Flat position, favourable sell-Entropy edge (+50 bps) -> blocked by fee guard
        set_book(&t.eb(), 100.50, 100.52, 50.0);
        set_book(&t.hb(), 99.98, 100.00, 50.0);
        assert!(t.run_scan().is_none(), "flat open must be blocked when fee_guard is active");

        // Short Entropy (-0.3 base = ~$30), favourable buy-Entropy edge ->
        // reducing close IS allowed and capped to <= 0.3 base (cannot overshoot through zero into a new long)
        t.set_pos(-0.3, 0.3);
        set_book(&t.eb(), 99.48, 99.50, 50.0);
        set_book(&t.hb(), 100.00, 100.02, 50.0);
        let plan = t.run_scan().expect("reducing close must remain allowed under fee guard");
        assert_eq!(plan.0, E);
        assert_eq!(plan.1, H);
        assert!(
            plan.2.qty <= 0.3 + 1e-9,
            "close must be capped to existing position (got qty={})",
            plan.2.qty
        );

        // 2. fee_guard=auto on dex=io (e.g. 0.1 bps Entropy rebate vs 0.9 bps live) -> warn-only, opens allowed!
        let t_io = make_engine_with(0.0, 10.0, 10.0, 0.0, |c| {
            c.entropy.hl_dex = "io".to_string();
            c.entropy.fee_bps = 0.1;
            c.fee_guard = FeeGuardMode::Auto;
        });
        t_io.e.fee.set(0.1);
        *t_io.e.live_fee.borrow_mut() = Ok(Some(0.9));
        msgs();
        t_io.eng.check_startup_fee_guard().await;
        assert!(!t_io.eng.st.borrow().fee_guard_block_opens);
        let io_logs = msgs();
        assert!(
            io_logs.iter().any(|m| m.contains("[FEE-GUARD]") && m.contains("warning only")),
            "{io_logs:?}"
        );
        set_book(&t_io.eb(), 100.50, 100.52, 50.0);
        set_book(&t_io.hb(), 99.98, 100.00, 50.0);
        assert!(t_io.run_scan().is_some(), "auto on dex=io must warn only and allow opens");

        // 3. fee_guard=block on dex=io -> blocks opens even on io
        let t_io_blk = make_engine_with(0.0, 10.0, 10.0, 0.0, |c| {
            c.entropy.hl_dex = "io".to_string();
            c.entropy.fee_bps = 0.1;
            c.fee_guard = FeeGuardMode::Block;
        });
        t_io_blk.e.fee.set(0.1);
        *t_io_blk.e.live_fee.borrow_mut() = Ok(Some(0.9));
        t_io_blk.eng.check_startup_fee_guard().await;
        assert!(t_io_blk.eng.st.borrow().fee_guard_block_opens);

        // 4. fee_guard=warn on dex=xyz -> warns only, never blocks
        let t_warn = make_engine_with(0.0, 10.0, 10.0, 0.0, |c| {
            c.entropy.hl_dex = "xyz".to_string();
            c.entropy.fee_bps = 0.9;
            c.fee_guard = FeeGuardMode::Warn;
        });
        t_warn.e.fee.set(0.9);
        *t_warn.e.live_fee.borrow_mut() = Ok(Some(9.0));
        t_warn.eng.check_startup_fee_guard().await;
        assert!(!t_warn.eng.st.borrow().fee_guard_block_opens);

        // 5. fee_guard=off on dex=xyz -> skips check completely (no logs, no block)
        let t_off = make_engine_with(0.0, 10.0, 10.0, 0.0, |c| {
            c.entropy.hl_dex = "xyz".to_string();
            c.entropy.fee_bps = 0.9;
            c.fee_guard = FeeGuardMode::Off;
        });
        t_off.e.fee.set(0.9);
        *t_off.e.live_fee.borrow_mut() = Ok(Some(9.0));
        msgs();
        t_off.eng.check_startup_fee_guard().await;
        assert!(!t_off.eng.st.borrow().fee_guard_block_opens);
        assert!(msgs().is_empty(), "fee_guard=off must skip the check without logging");

        // 6. Live fee (0.9 bps) <= configured (0.9 bps) on xyz -> fee guard inactive, opens allowed
        let t_ok = make_engine_with(0.0, 10.0, 10.0, 0.0, |c| {
            c.entropy.hl_dex = "xyz".to_string();
            c.entropy.fee_bps = 0.9;
            c.fee_guard = FeeGuardMode::Auto;
        });
        t_ok.e.fee.set(0.9);
        *t_ok.e.live_fee.borrow_mut() = Ok(Some(0.9));
        t_ok.eng.check_startup_fee_guard().await;
        assert!(!t_ok.eng.st.borrow().fee_guard_block_opens);
        set_book(&t_ok.eb(), 100.50, 100.52, 50.0);
        set_book(&t_ok.hb(), 99.98, 100.00, 50.0);
        assert!(t_ok.run_scan().is_some(), "open must be allowed when configured >= live fee");

        // 7. Metadata fetch error -> warn only, do NOT block opens
        let t_err = make_engine_with(0.0, 10.0, 10.0, 0.0, |c| {
            c.entropy.hl_dex = "xyz".to_string();
            c.entropy.fee_bps = 0.9;
            c.fee_guard = FeeGuardMode::Auto;
        });
        t_err.e.fee.set(0.9);
        *t_err.e.live_fee.borrow_mut() = Err(VenueError::timeout());
        msgs();
        t_err.eng.check_startup_fee_guard().await;
        assert!(!t_err.eng.st.borrow().fee_guard_block_opens);
        let err_logs = msgs();
        assert!(
            err_logs.iter().any(|m| m.contains("[FEE-GUARD]") && m.contains("live fee check failed")),
            "{err_logs:?}"
        );
        set_book(&t_err.eb(), 100.50, 100.52, 50.0);
        set_book(&t_err.hb(), 99.98, 100.00, 50.0);
        assert!(t_err.run_scan().is_some(), "lookup error must warn only and allow opens");
    })
}
