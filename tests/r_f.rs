//! [R-F] Review of area F (engine decision side: startup / scan / thresholds / lots / midline / caps).
//! Regression tests for divergences found against the Python ground truth (expected values from CPython
//! running `entropy_arb/engine.py`), plus an ignored differential harness for `_scan`.
//! See NOTES/review-F-engine-decide.md.
#![allow(dead_code, unused_imports)]

use async_trait::async_trait;
use entropy_arb_rs::book::{plan_arb, ArbPlan, OrderBook, PlanParams, RawLevel, SharedBook};
use entropy_arb_rs::clock::{self, TestClock};
use entropy_arb_rs::config::{ConfVenueKind, Config, RiskConf, SingleLegConf, VenueConf};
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
    let d = std::env::temp_dir().join(format!("r_f_{}_{}", std::process::id(), N.fetch_add(1, Ordering::SeqCst)));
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
        fee_guard: entropy_arb_rs::config::FeeGuardMode::Auto,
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

// =============================================================================================
// Differential harness for `_scan` (not a regression test): R_F_SCAN=<json from gen_scan.py>
// =============================================================================================

fn jf(v: &serde_json::Value) -> f64 {
    match v {
        serde_json::Value::String(s) => s.parse::<f64>().expect("float repr"),
        serde_json::Value::Number(n) => n.as_f64().expect("num"),
        other => panic!("not a float: {other:?}"),
    }
}

fn jlevels(v: &serde_json::Value) -> Vec<RawLevel> {
    v.as_array()
        .expect("levels")
        .iter()
        .map(|l| RawLevel::new(l[0].as_str().expect("px"), l[1].as_str().expect("sz")))
        .collect()
}

fn jlot(l: &serde_json::Value) -> Lot {
    let a = l.as_array().expect("lot");
    let h = if a.len() < 3 {
        LotH::Absent
    } else if a[2].is_null() {
        LotH::Null
    } else {
        LotH::Px(jf(&a[2]))
    };
    Lot { qty: jf(&a[0]), prem: jf(&a[1]), h }
}

fn lot_repr(l: &Lot) -> serde_json::Value {
    let mut v = vec![serde_json::Value::String(repr_f64(l.qty)), serde_json::Value::String(repr_f64(l.prem))];
    match l.h {
        LotH::Absent => {}
        LotH::Null => v.push(serde_json::Value::Null),
        LotH::Px(p) => v.push(serde_json::Value::String(repr_f64(p))),
    }
    serde_json::Value::Array(v)
}

/// Engine of one `gen_scan.py` scenario (config, positions, caps, lots, margin snapshots; no books).
fn scan_setup(sc: &serde_json::Value) -> T {
    let c = &sc["cfg"];
    let e = &sc["eng"];
    let t = make_engine_with(5.0, 4.0, 3.0, 0.0, |cfg| {
        cfg.midline_bps = jf(&c["midline_bps"]);
        cfg.upper_bps = jf(&c["upper_bps"]);
        cfg.lower_bps = jf(&c["lower_bps"]);
        cfg.take_fraction = jf(&c["take_fraction"]);
        cfg.max_order_notional = jf(&c["max_order_notional"]);
        cfg.inventory_scale_bps = jf(&c["inventory_scale_bps"]);
        cfg.inventory_floor_frac = jf(&c["inventory_floor_frac"]);
        cfg.leg_slippage_bps = jf(&c["leg_slippage_bps"]);
        cfg.hedge_leg_slippage_bps = jf(&c["hedge_leg_slippage_bps"]);
        cfg.net_tolerance_base = jf(&c["net_tolerance_base"]);
        cfg.net_trade_tolerance_usd = jf(&c["net_trade_tolerance_usd"]);
        cfg.no_loss_exit = c["no_loss_exit"].as_bool().expect("bool");
        cfg.exit_min_edge_bps = jf(&c["exit_min_edge_bps"]);
        cfg.take_profit_bps = jf(&c["take_profit_bps"]);
        cfg.order_margin_frac = jf(&c["order_margin_frac"]);
        cfg.order_cap_frac = jf(&c["order_cap_frac"]);
        cfg.leverage = c["leverage"].as_i64().expect("lev");
        cfg.edge_scale_full_bps = jf(&c["edge_scale_full_bps"]);
        cfg.edge_scale_min_frac = jf(&c["edge_scale_min_frac"]);
        cfg.risk.enabled = c["risk_enabled"].as_bool().expect("bool");
        cfg.risk.reserve_usd = jf(&c["risk_reserve_usd"]);
        cfg.risk.hedge_reserve_usd = jf(&c["risk_hedge_reserve_usd"]);
        cfg.risk.min_open_distance = jf(&c["risk_min_open_distance"]);
        cfg.risk.gate_fail_closed = c["risk_gate_fail_closed"].as_bool().expect("bool");
        if let Some(cb) = c.get("close_bps") {
            cfg.close_bps = if cb.is_null() { None } else { Some(jf(cb)) };
        }
        if c.get("premium_persist_sec").is_some() {
            cfg.premium_persist_sec = jf(&c["premium_persist_sec"]);
            cfg.hedge_quiet_sec = jf(&c["hedge_quiet_sec"]);
            cfg.io_momentum_sec = jf(&c["io_momentum_sec"]);
            cfg.io_momentum_bps = jf(&c["io_momentum_bps"]);
            cfg.midline_window_h = jf(&c["midline_window_h"]);
        }
    });
    t.e.fee.set(jf(&e["e_fee"]));
    t.h.fee.set(jf(&e["h_fee"]));
    {
        let mut st = t.eng.st.borrow_mut();
        st.step = jf(&e["step"]);
        st.min_base = jf(&e["min_base"]);
        st.min_notional = jf(&e["min_notional"]);
        st.v[0].position = jf(&e["e_pos"]);
        st.v[1].position = jf(&e["h_pos"]);
        st.v[0].cap_usd = jf(&e["e_cap"]);
        st.v[1].cap_usd = jf(&e["h_cap"]);
        st.lots = e["lots"].as_array().expect("lots").iter().map(jlot).collect();
        st.lots_side = e["lots_side"].as_i64().expect("side");
        let n = now();
        for (i, sn) in e["snaps"].as_array().expect("snaps").iter().enumerate() {
            st.v[i].margin = if sn.is_null() {
                None
            } else {
                let leg = Leg {
                    venue: if i == 0 { "entropy".into() } else { "hedge".into() },
                    symbol: "ABC".into(),
                    side: sn["side"].as_i64().expect("side") as i32,
                    qty: jf(&sn["qty"]),
                    mark: jf(&sn["mark"]),
                    liq_px: if sn["liq_px"].is_null() { None } else { Some(jf(&sn["liq_px"])) },
                    equity: jf(&sn["equity"]),
                    mmr: jf(&sn["mmr"]),
                    liq_fee: 0.0,
                };
                Some(MarginSnap { leg, free: jf(&sn["free"]), equity: jf(&sn["equity"]), ts: n - jf(&sn["age"]) })
            };
        }
    }
    t
}

/// Build the engine of one scenario, run the two-pass scan, return a JSON shaped like the Python output.
fn scan_scenario(sc: &serde_json::Value) -> serde_json::Value {
    let t = scan_setup(sc);
    let b = &sc["books"];
    t.eb().borrow_mut().apply_hl(&jlevels(&b["eb"]), &jlevels(&b["ea"]), 0).expect("book");
    t.hb().borrow_mut().apply_hl(&jlevels(&b["hb"]), &jlevels(&b["ha"]), 0).expect("book");
    let _ = msgs();
    let best = t.run_scan();
    let best = match best {
        None => serde_json::Value::Null,
        Some((_buy, sell, p)) => serde_json::json!({
            "dir": if sell == E { "sell_entropy" } else { "buy_entropy" },
            "qty": repr_f64(p.qty), "buy_limit": repr_f64(p.buy_limit), "sell_limit": repr_f64(p.sell_limit),
            "buy_notional": repr_f64(p.buy_notional), "sell_notional": repr_f64(p.sell_notional),
            "exp": repr_f64(p.exp_edge_usd()),
        }),
    };
    let st = t.eng.st.borrow();
    serde_json::json!({
        "best": best,
        "msgs": msgs(),
        "lots": st.lots.iter().map(lot_repr).collect::<Vec<_>>(),
        "lots_side": st.lots_side,
        "armed": [st.armed[0].is_some(), st.armed[1].is_some()],
    })
}

#[test]
// Differential harness: a no-op unless its env var names a vector file (was `#[ignore = "harness"]`).
fn scan_diff_harness() {
    let Ok(p) = std::env::var("R_F_SCAN") else { return };
    let all: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(p).expect("read")).expect("json");
    let mut bad = 0;
    for (i, sc) in all.as_array().expect("list").iter().enumerate() {
        let got = run(|| async { scan_scenario(sc) });
        if got != sc["out"] {
            bad += 1;
            if bad <= 8 {
                eprintln!("#{i} MISMATCH\n  scenario: {}\n  python: {}\n  rust:   {}", sc, sc["out"], got);
            }
        }
    }
    eprintln!("scan_diff_harness: {bad} mismatches of {}", all.as_array().map_or(0, |a| a.len()));
    assert_eq!(bad, 0);
}

// =============================================================================================
// Differential harness for the lot book: R_F_LOTS=<json from gen_lots.py>
// =============================================================================================

/// `re.sub(r', "ts": [0-9.e+-]+\}$', '}', txt)`
fn strip_ts(txt: &str) -> String {
    regex::Regex::new(r#", "ts": [0-9.e+-]+\}$"#).unwrap().replace(txt, "}").into_owned()
}

fn jopt(v: &serde_json::Value) -> Option<f64> {
    if v.is_null() {
        None
    } else {
        Some(jf(v))
    }
}

fn lots_seq(sc: &serde_json::Value) -> Vec<serde_json::Value> {
    let s = &sc["setup"];
    let t = make_engine_with(5.0, 4.0, 3.0, 0.0, |cfg| {
        cfg.exit_min_edge_bps = jf(&s["exit_min"]);
        cfg.leg_slippage_bps = jf(&s["leg_slip"]);
        cfg.hedge_leg_slippage_bps = jf(&s["hleg_slip"]);
    });
    t.e.fee.set(jf(&s["e_fee"]));
    t.h.fee.set(jf(&s["h_fee"]));
    {
        let mut st = t.eng.st.borrow_mut();
        st.step = jf(&s["step"]);
        st.min_base = jf(&s["min_base"]);
        st.min_notional = jf(&s["min_notional"]);
    }
    let mut out = Vec::new();
    for op in sc["ops"].as_array().expect("ops") {
        let _ = msgs();
        let mut r = serde_json::Map::new();
        match op["op"].as_str().expect("op") {
            "books" => {
                let s100 = "100";
                t.eb()
                    .borrow_mut()
                    .apply_hl(&[RawLevel::new(op["eb"].as_str().unwrap(), s100)], &[RawLevel::new(op["ea"].as_str().unwrap(), s100)], 0)
                    .expect("book");
                t.hb()
                    .borrow_mut()
                    .apply_hl(&[RawLevel::new(op["hb"].as_str().unwrap(), s100)], &[RawLevel::new(op["ha"].as_str().unwrap(), s100)], 0)
                    .expect("book");
            }
            "fill" => {
                let sign = op["sign"].as_i64().unwrap();
                let (q, pre) = (jf(&op["qty"]), jf(&op["pre"]));
                t.eng.lots_fill(sign, q, jf(&op["prem"]), pre, jopt(&op["h"]));
                t.eng.st.borrow_mut().v[0].position = pre + sign as f64 * q;
            }
            "sync" => {
                t.eng.st.borrow_mut().v[0].position = jf(&op["pos"]);
                t.eng.st.borrow_mut().lots_hold = op["hold"].as_bool().unwrap();
                t.eng.lots_sync();
                t.eng.st.borrow_mut().lots_hold = false;
            }
            "take" => t.eng.lots_take(jf(&op["qty"]), jopt(&op["h"])),
            "nlc" => {
                t.eng.cfg.borrow_mut().take_profit_bps = jf(&op["tpb"]);
                let ent_buy = op["ent_buy"].as_bool().unwrap();
                let (buy, sell) = if ent_buy { (E, H) } else { (H, E) };
                let (q, bl, sl) = (jf(&op["q"]), jf(&op["bl"]), jf(&op["sl"]));
                let plan = ArbPlan {
                    qty: q,
                    buy_limit: bl,
                    sell_limit: sl,
                    buy_notional: q * bl,
                    sell_notional: q * sl,
                    q_max: q,
                    q_max_notional: q * bl,
                    top_premium_bps: 0.0,
                    marginal_premium_bps: 0.0,
                    buy_fee: 0.0,
                    sell_fee: 0.0,
                };
                t.eng.st.borrow_mut().last_skiplog = 0.0;
                let d = if ent_buy { Direction::BuyEntropy } else { Direction::SellEntropy };
                let p = t.eng.no_loss_cap(buy, sell, plan, d, op["tp"].as_bool().unwrap());
                r.insert(
                    "plan".into(),
                    match p {
                        None => serde_json::Value::Null,
                        Some(p) => serde_json::json!([repr_f64(p.qty), repr_f64(p.buy_notional), repr_f64(p.sell_notional)]),
                    },
                );
            }
            other => panic!("op {other}"),
        }
        let st = t.eng.st.borrow();
        r.insert("lots".into(), serde_json::Value::Array(st.lots.iter().map(lot_repr).collect()));
        r.insert("side".into(), serde_json::json!(st.lots_side));
        drop(st);
        r.insert("msgs".into(), serde_json::json!(msgs()));
        r.insert("allowed".into(), serde_json::json!(repr_f64(t.eng.lots_allowed(3.0, None, None))));
        let file = std::fs::read_to_string(&t.eng.paths.lots_write).ok().map(|txt| strip_ts(&txt));
        r.insert("file".into(), serde_json::json!(file));
        out.push(serde_json::Value::Object(r));
    }
    out
}

#[test]
// Differential harness: a no-op unless its env var names a vector file (was `#[ignore = "harness"]`).
fn lots_diff_harness() {
    let Ok(p) = std::env::var("R_F_LOTS") else { return };
    let all: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(p).expect("read")).expect("json");
    let mut bad = 0;
    for (i, sc) in all.as_array().expect("list").iter().enumerate() {
        let got = run(|| async { lots_seq(sc) });
        let want = sc["res"].as_array().expect("res");
        for (k, (g, w)) in got.iter().zip(want.iter()).enumerate() {
            let mut w = w.clone();
            let mut g = g.clone();
            // `sum()` over no lots is the int 0 in Python: compare the allowed qty as a float
            let wa = jf(&w["allowed"]);
            let ga = jf(&g["allowed"]);
            w["allowed"] = serde_json::Value::Null;
            g["allowed"] = serde_json::Value::Null;
            if g != w || wa != ga {
                bad += 1;
                if bad <= 8 {
                    eprintln!("#{i} op {k} MISMATCH\n  ops: {}\n  python: {} allowed {wa}\n  rust:   {} allowed {ga}", sc["ops"], w, g);
                }
                break;
            }
        }
    }
    eprintln!("lots_diff_harness: {bad} mismatches of {}", all.as_array().map_or(0, |a| a.len()));
    assert_eq!(bad, 0);
}

// =============================================================================================
// Differential harness for `_lots_init`: R_F_INIT=<json from gen_init.py>
// =============================================================================================

fn entry_of(v: &serde_json::Value) -> Result<Option<f64>, VenueError> {
    if v.is_null() {
        Ok(None)
    } else if v.as_str() == Some("err") {
        Err(VenueError::new("RuntimeError", "boom"))
    } else {
        Ok(Some(jf(v)))
    }
}

async fn init_case(sc: &serde_json::Value) -> serde_json::Value {
    let t = make_engine(5.0, 4.0, 3.0);
    {
        let mut st = t.eng.st.borrow_mut();
        st.step = 0.1;
        st.min_base = 0.1;
        st.min_notional = 10.0;
        st.v[0].position = jf(&sc["pos"]);
    }
    let path = t.eng.paths.lots_read.clone();
    if let Some(txt) = sc["text"].as_str() {
        std::fs::write(&path, txt).expect("write");
    }
    *t.e.entry.borrow_mut() = entry_of(&sc["entry"][0]);
    *t.h.entry.borrow_mut() = entry_of(&sc["entry"][1]);
    let _ = msgs();
    t.eng.lots_init().await;
    let ps = path.display().to_string();
    let file = std::fs::read_to_string(&t.eng.paths.lots_write).ok().map(|txt| strip_ts(&txt));
    let st = t.eng.st.borrow();
    serde_json::json!({
        "lots": st.lots.iter().map(lot_repr).collect::<Vec<_>>(),
        "side": st.lots_side,
        "msgs": msgs().iter().map(|m| m.replace(&ps, "<PATH>")).collect::<Vec<_>>(),
        "file": file,
    })
}

#[test]
// Differential harness: a no-op unless its env var names a vector file (was `#[ignore = "harness"]`).
fn init_diff_harness() {
    let Ok(p) = std::env::var("R_F_INIT") else { return };
    let all: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(p).expect("read")).expect("json");
    let mut bad = 0;
    let unreadable = |m: &serde_json::Value| -> serde_json::Value {
        // the `%r` of the exception is cosmetic (DESIGN §13): compare up to the colon
        let v: Vec<serde_json::Value> = m
            .as_array()
            .unwrap()
            .iter()
            .map(|s| {
                let s = s.as_str().unwrap();
                match s.find(" unreadable: ") {
                    Some(i) => serde_json::json!(format!("{} unreadable: <EXC {}>", &s[..i], s[i + 13..].split('(').next().unwrap())),
                    None => serde_json::json!(s),
                }
            })
            .collect();
        serde_json::Value::Array(v)
    };
    for (i, sc) in all.as_array().expect("list").iter().enumerate() {
        let mut got = run(|| init_case(sc));
        let mut want = sc["out"].clone();
        got["msgs"] = unreadable(&got["msgs"]);
        want["msgs"] = unreadable(&want["msgs"]);
        if got != want {
            bad += 1;
            if bad <= 12 {
                eprintln!("#{i} MISMATCH text={:?} pos={} entry={}\n  python: {}\n  rust:   {}", sc["text"], sc["pos"], sc["entry"], want, got);
            }
        }
    }
    eprintln!("init_diff_harness: {bad} mismatches of {}", all.as_array().map_or(0, |a| a.len()));
    assert_eq!(bad, 0);
}

// =============================================================================================
// Differential harness for `_seed_midline_history` + `_refresh_midline`: R_F_MID=<json from gen_mid.py>
// =============================================================================================

fn mid_case(sc: &serde_json::Value) -> serde_json::Value {
    let t = make_engine_with(5.0, 4.0, 3.0, 0.0, |cfg| {
        cfg.midline_window_h = jf(&sc["window_h"]);
        cfg.midline_bps = jf(&sc["midline0"]);
        cfg.upper_bps = jf(&sc["upper"]);
        cfg.lower_bps = jf(&sc["lower"]);
    });
    let now_py = jf(&sc["now"]);
    set_wall(now_py);
    let path = t.eng.paths.midline_seed_csv.clone();
    std::fs::write(&path, sc["csv"].as_str().unwrap()).expect("write");
    t.eng.st.borrow_mut().armed = [Some(1.0), None];
    let _ = msgs();
    t.eng.seed_midline_history();
    let (hist, sell) = {
        let st = t.eng.st.borrow();
        let f = |d: &std::collections::VecDeque<(f64, f64)>| -> Vec<serde_json::Value> {
            d.iter().map(|(a, b)| serde_json::json!([repr_f64(*a), repr_f64(*b)])).collect()
        };
        (f(&st.prem_hist), f(&st.sell_hist))
    };
    let med = t.eng.refresh_midline(now_py);
    let ps = path.display().to_string();
    let st = t.eng.st.borrow();
    serde_json::json!({
        "hist": hist, "sell": sell,
        "med": med.map(repr_f64),
        "midline": repr_f64(t.eng.cfg.borrow().midline_bps),
        "ready": st.midline_ready,
        "armed": [st.armed[0].is_some(), st.armed[1].is_some()],
        "left": st.prem_hist.len(),
        "msgs": msgs().iter().map(|m| m.replace(&ps, "<PATH>")).collect::<Vec<_>>(),
    })
}

#[test]
// Differential harness: a no-op unless its env var names a vector file (was `#[ignore = "harness"]`).
fn mid_diff_harness() {
    let Ok(p) = std::env::var("R_F_MID") else { return };
    let all: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(p).expect("read")).expect("json");
    let mut bad = 0;
    for (i, sc) in all.as_array().expect("list").iter().enumerate() {
        let got = run(|| async { mid_case(sc) });
        if got != sc["out"] {
            bad += 1;
            if bad <= 6 {
                let (g, w) = (got.to_string(), sc["out"].to_string());
                let k = g.bytes().zip(w.bytes()).take_while(|(a, b)| a == b).count();
                eprintln!(
                    "#{i} MISMATCH at {k}\n  python: …{}\n  rust:   …{}\n  msgs py {} rs {}",
                    &w[k.saturating_sub(80)..(k + 200).min(w.len())],
                    &g[k.saturating_sub(80)..(k + 200).min(g.len())],
                    sc["out"]["msgs"],
                    got["msgs"]
                );
            }
        }
    }
    eprintln!("mid_diff_harness: {bad} mismatches of {}", all.as_array().map_or(0, |a| a.len()));
    assert_eq!(bad, 0);
}

// =============================================================================================
// Differential harness for `_update_caps` + `_order_notional`: R_F_CAPS=<json from gen_caps.py>
// =============================================================================================

const WFILES: [Option<&str>; 8] = [
    None,
    Some("weights:\n  ABC: 0.5\n"),
    Some("weights:\n  abc: 0.25\nbuffer_hl: 10\nbuffer_lighter: 30\n"),
    Some("weights:\n  OTHER: 1\n"),
    Some("weights: {}\n"),
    Some("weights:\n  ABC: -1\n"),
    Some("weights:\n  ABC: 1.0\nbuffer_entropy: 100\n"),
    Some("weights:\n  ABC: 0.4\nbuffer_hedge: 0\nbuffer_entropy: 0\n"),
];

fn caps_seq(sc: &serde_json::Value) -> Vec<serde_json::Value> {
    let s = &sc["setup"];
    let t = make_engine_with(5.0, 4.0, 3.0, 0.0, |cfg| {
        cfg.leverage = s["leverage"].as_i64().unwrap();
        cfg.hard_cap_usd = jf(&s["hard_cap_usd"]);
        cfg.order_margin_frac = jf(&s["order_margin_frac"]);
        cfg.order_cap_frac = jf(&s["order_cap_frac"]);
        cfg.max_order_notional = jf(&s["max_order_notional"]);
        cfg.risk.enabled = s["risk"][0].as_bool().unwrap();
        cfg.risk.reserve_usd = jf(&s["risk"][1]);
        cfg.risk.hedge_reserve_usd = jf(&s["risk"][2]);
    });
    {
        let mut st = t.eng.st.borrow_mut();
        st.step = 0.1;
        st.min_base = 0.1;
        st.min_notional = 11.0;
    }
    let wpath = t.eng.paths.weights_file.clone();
    let mut out = Vec::new();
    for op in sc["ops"].as_array().unwrap() {
        let w = op["w"].as_i64().unwrap();
        if w >= 0 {
            match WFILES[w as usize] {
                None => {
                    let _ = std::fs::remove_file(&wpath);
                }
                Some(txt) => std::fs::write(&wpath, txt).unwrap(),
            }
        }
        let n = jf(&op["now"]);
        set_wall(n);
        let pos = jf(&op["pos"]);
        {
            let mut st = t.eng.st.borrow_mut();
            st.v[0].equity = jopt(&op["ee"]);
            st.v[1].equity = jopt(&op["he"]);
            st.eq_ok_ts = [jopt(&op["e_age"]).map_or(0.0, |a| n - a), jopt(&op["h_age"]).map_or(0.0, |a| n - a)];
            st.v[0].position = pos;
            st.v[1].position = -pos;
            for i in 0..2 {
                st.v[i].margin = if op["snap"].as_bool().unwrap() {
                    Some(MarginSnap {
                        leg: Leg {
                            venue: String::new(),
                            symbol: "ABC".into(),
                            side: 0,
                            qty: 0.0,
                            mark: 100.0,
                            liq_px: None,
                            equity: 0.0,
                            mmr: 0.05,
                            liq_fee: 0.0,
                        },
                        free: jf(&op["free"][i]),
                        equity: 0.0,
                        ts: n,
                    })
                } else {
                    None
                };
            }
            st.last_skiplog = 0.0;
        }
        if op["book"].as_bool().unwrap() {
            set_book(&t.eb(), 99.5, 100.5, 50.0);
            set_book(&t.hb(), 99.0, 100.0, 50.0);
        }
        let _ = msgs();
        let err = t.eng.update_caps(n).err().map(|e| e.class.clone());
        let on = t.eng.order_notional(H, E, n);
        let st = t.eng.st.borrow();
        out.push(serde_json::json!({
            "err": err, "caps": [repr_f64(st.v[0].cap_usd), repr_f64(st.v[1].cap_usd)], "on": repr_f64(on), "msgs": msgs(),
        }));
    }
    out
}

#[test]
// Differential harness: a no-op unless its env var names a vector file (was `#[ignore = "harness"]`).
fn caps_diff_harness() {
    let Ok(p) = std::env::var("R_F_CAPS") else { return };
    let all: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(p).expect("read")).expect("json");
    let mut bad = 0;
    for (i, sc) in all.as_array().expect("list").iter().enumerate() {
        let got = run(|| async { caps_seq(sc) });
        for (k, (g, w)) in got.iter().zip(sc["res"].as_array().unwrap()).enumerate() {
            if g != w {
                bad += 1;
                if bad <= 8 {
                    eprintln!("#{i} op {k} MISMATCH\n  ops: {}\n  python: {}\n  rust:   {}", sc["ops"], w, g);
                }
                break;
            }
        }
    }
    eprintln!("caps_diff_harness: {bad} mismatches of {}", all.as_array().map_or(0, |a| a.len()));
    assert_eq!(bad, 0);
}

fn plan_json(best: Option<(VenueId, VenueId, ArbPlan)>) -> serde_json::Value {
    match best {
        None => serde_json::Value::Null,
        Some((_buy, sell, p)) => serde_json::json!({
            "dir": if sell == E { "sell_entropy" } else { "buy_entropy" },
            "qty": repr_f64(p.qty), "buy_limit": repr_f64(p.buy_limit), "sell_limit": repr_f64(p.sell_limit),
            "buy_notional": repr_f64(p.buy_notional), "sell_notional": repr_f64(p.sell_notional),
            "exp": repr_f64(p.exp_edge_usd()),
        }),
    }
}

/// `gen_scan2.py`: the same scenario state, then a timeline of book frames and single scans.
fn scan2_scenario(sc: &serde_json::Value) -> Vec<serde_json::Value> {
    let t = scan_setup(sc);
    {
        let mut st = t.eng.st.borrow_mut();
        st.midline_ready = sc["ready"].as_bool().unwrap();
        for _ in 0..sc["nhist"].as_u64().unwrap() {
            st.prem_hist.push_back((0.0, 0.0));
        }
    }
    let mut out = Vec::new();
    for ev in sc["events"].as_array().unwrap() {
        set_wall(T0 + jf(&ev["t"]));
        match ev["k"].as_str().unwrap() {
            "eb" => t.eb().borrow_mut().apply_hl(&jlevels(&ev["b"]), &jlevels(&ev["a"]), 0).expect("book"),
            "hb" => t.hb().borrow_mut().apply_hl(&jlevels(&ev["b"]), &jlevels(&ev["a"]), 0).expect("book"),
            _ => {
                let _ = msgs();
                let best = t.eng.scan(now());
                let st = t.eng.st.borrow();
                out.push(serde_json::json!({
                    "best": plan_json(best),
                    "msgs": msgs(),
                    "armed": st.armed.iter().map(|a| a.map(repr_f64)).collect::<Vec<_>>(),
                    "lots": st.lots.iter().map(lot_repr).collect::<Vec<_>>(),
                }));
            }
        }
    }
    out
}

#[test]
// Differential harness: a no-op unless its env var names a vector file (was `#[ignore = "harness"]`).
fn scan2_diff_harness() {
    let Ok(p) = std::env::var("R_F_SCAN2") else { return };
    let all: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(p).expect("read")).expect("json");
    let mut bad = 0;
    for (i, sc) in all.as_array().expect("list").iter().enumerate() {
        let got = run(|| async { scan2_scenario(sc) });
        for (k, (g, w)) in got.iter().zip(sc["out"].as_array().unwrap()).enumerate() {
            if g != w {
                bad += 1;
                if bad <= 6 {
                    eprintln!("#{i} scan {k} MISMATCH\n  cfg: {}\n  events: {}\n  python: {}\n  rust:   {}", sc["cfg"], sc["events"], w, g);
                }
                break;
            }
        }
    }
    eprintln!("scan2_diff_harness: {bad} mismatches of {}", all.as_array().map_or(0, |a| a.len()));
    assert_eq!(bad, 0);
}

// =============================================================================================
// Regression tests (expected values from CPython 3.12 running the engine.py code paths)
// =============================================================================================

/// The deterministic sample set of the NaN median tests: `((i*37) % 101)/4 - 12.5`, NaN at 10/57/100/150.
fn nan_samples(n: usize) -> Vec<f64> {
    let mut v: Vec<f64> = (0..200).map(|i| ((i * 37) % 101) as f64 / 4.0 - 12.5).collect();
    for j in [10, 57, 100, 150] {
        v[j] = f64::NAN;
    }
    v.truncate(n);
    v
}

/// R-F-1: `_refresh_midline`'s `sorted()` with a NaN in the window. CPython's list.sort (timsort, `<` only)
/// gives a deterministic order; 61 samples -> median 0.0 (midline moves, log line).
/// python3.12: `sorted(vals[:61])` -> middle element 0.0.
#[test]
fn r_f_1_midline_median_nan_61_matches_cpython() {
    run(|| async {
        let t = make_engine_with(5.0, 4.0, 3.0, 0.0, |c| c.midline_window_h = 24.0);
        {
            let mut st = t.eng.st.borrow_mut();
            for p in nan_samples(61) {
                st.prem_hist.push_back((now(), p));
            }
        }
        let _ = msgs();
        let med = t.eng.refresh_midline(now());
        assert_eq!(med.map(repr_f64), Some("0.0".to_string()));
        assert_eq!(t.eng.cfg.borrow().midline_bps, 0.0);
        assert_eq!(msgs(), vec!["[MIDLINE] +5.00 -> +0.00 bps (median of 61 min, window 24h) band now [-3.00, +4.00]".to_string()]);
    })
}

/// R-F-1b: 200 samples with 4 NaN: CPython's median is NaN, so `abs(nan - midline) >= 0.1` is False:
/// the midline stays, no log, `_midline_ready` = True. (The Rust std sort may panic here: "user-provided
/// comparison function does not correctly implement a total order", which kills the midline task.)
#[test]
fn r_f_1b_midline_median_nan_200_matches_cpython() {
    run(|| async {
        let t = make_engine_with(5.0, 4.0, 3.0, 0.0, |c| c.midline_window_h = 24.0);
        {
            let mut st = t.eng.st.borrow_mut();
            for p in nan_samples(200) {
                st.prem_hist.push_back((now(), p));
            }
        }
        let _ = msgs();
        let med = t.eng.refresh_midline(now());
        assert!(med.is_some_and(f64::is_nan), "{med:?}");
        assert_eq!(t.eng.cfg.borrow().midline_bps, 5.0);
        assert!(t.eng.st.borrow().midline_ready);
        assert!(msgs().is_empty());
    })
}

/// Differential harness for the CPython sort port: R_F_SORT=<json from gen_sort.py (python3.12)>.
#[test]
// Differential harness: a no-op unless its env var names a vector file (was `#[ignore = "harness"]`).
fn sort_diff_harness() {
    let Ok(p) = std::env::var("R_F_SORT") else { return };
    let all: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(p).expect("read")).expect("json");
    let mut bad = 0;
    for (i, sc) in all.as_array().unwrap().iter().enumerate() {
        let keys: Vec<f64> = sc["k"].as_array().unwrap().iter().map(|v| v.as_str().unwrap().parse::<f64>().unwrap()).collect();
        let want: Vec<usize> = sc["p"].as_array().unwrap().iter().map(|v| v.as_u64().unwrap() as usize).collect();
        let got = entropy_arb_rs::engine::midline::py_sort_order(&keys);
        if got != want {
            bad += 1;
            if bad <= 3 {
                eprintln!("#{i} n={} MISMATCH", keys.len());
            }
        }
    }
    eprintln!("sort_diff_harness: {bad} mismatches of {}", all.as_array().map_or(0, |a| a.len()));
    assert_eq!(bad, 0);
}

/// R-F-2: `_lots_take` sorts with CPython's list.sort. With a NaN rank the order is CPython's, not a
/// "NaN equals everything" insertion order. python (engine.py `_lots_take(1.0)` on prems [3, 1, nan, 0],
/// h 1.0, side +1): `[[1.0, 1.0, 1.0], [1.0, 3.0, 1.0], [1.0, nan, 1.0]]` (the prem-0 lot is taken).
#[test]
fn r_f_2_lots_take_nan_rank_matches_cpython() {
    run(|| async {
        let t = make_engine(5.0, 4.0, 3.0);
        t.set_lots(vec![lot3(1.0, 3.0, 1.0), lot3(1.0, 1.0, 1.0), lot3(1.0, f64::NAN, 1.0), lot3(1.0, 0.0, 1.0)], 1);
        t.eng.lots_take(1.0, None);
        let prems: Vec<String> = t.eng.st.borrow().lots.iter().map(|l| repr_f64(l.prem)).collect();
        assert_eq!(prems, vec!["1.0", "3.0", "nan"]);
    })
}

/// The `seedbad.py` CSV: header + `nrows` rows `ts,prem,-3.500,-4.250`, `bad` inserted after byte 5 of row
/// `bad_row`; `tail` appended after the last newline.
fn bad_csv(nrows: usize, bad_row: usize, bad: &[u8], tail: &[u8]) -> Vec<u8> {
    let mut lines: Vec<Vec<u8>> = vec![b"minute_ts,premium_mean_bps,sell_edge_mean_bps,buy_edge_mean_bps".to_vec()];
    for i in 0..nrows {
        let mut l = format!("{},{:.3},-3.500,-4.250", 1_799_990_000 + 60 * i, (i % 17) as f64 - 8.25).into_bytes();
        if i == bad_row {
            let mut m = l[..5].to_vec();
            m.extend_from_slice(bad);
            m.extend_from_slice(&l[5..]);
            l = m;
        }
        lines.push(l);
    }
    let mut out = lines.join(&b'\n');
    out.push(b'\n');
    out.extend_from_slice(tail);
    out
}

/// R-F-3: a non-UTF-8 byte in the minutes CSV. Python's TextIOWrapper decodes 8192-byte chunks: every
/// complete line before the chunk holding the bad byte is seeded (257 rows here), then the
/// UnicodeDecodeError ends the seed with the WARNING (no `seeded` line). The Rust port seeded nothing.
/// python3.12 (`seedbad2.py`): 257 rows, last (1800005360.0, -7.25); repr 4701 chars ending
/// `", 1339, 1340, 'invalid start byte')"`.
#[test]
fn r_f_3_midline_seed_keeps_rows_before_bad_chunk() {
    for (nrows, bad_row, bad, tail, rows, last, rlen, prefix, suffix) in [
        (400usize, 300usize, &b"\xff"[..], &b""[..], 257usize, (1_800_005_360.0, -7.25), 4701usize,
         "UnicodeDecodeError('utf-8', b',-4.250\\n1800005480,-5.250,-3.", "3.500,-4.250\\n', 1339, 1340, 'invalid start byte')"),
        (1000, 500, &b"\xe2\x82"[..], &b""[..], 257, (1_800_005_360.0, -7.25), 8531,
         "UnicodeDecodeError('utf-8', b',-4.250\\n1800005480,-5.250,-3.", "020,-1.', 7645, 7647, 'invalid continuation byte')"),
        (400, 399, &b"\xe2"[..], &b""[..], 257, (1_800_005_360.0, -7.25), 4708,
         "UnicodeDecodeError('utf-8', b',-4.250\\n1800005480,-5.250,-3.", "4.250\\n', 4461, 4462, 'invalid continuation byte')"),
        (300, 299, &b""[..], &b"1800099999,1.0,2.0,\xe2\x82"[..], 300, (1_800_007_940.0, 1.75), 72,
         "UnicodeDecodeError('utf-8', b'\\xe2\\x82', 0, 2, 'unexpected end of data')", "'unexpected end of data')"),
    ] {
        run(|| async {
            let t = make_engine_with(5.0, 4.0, 3.0, 0.0, |c| c.midline_window_h = 24.0);
            set_wall(1_800_010_000.0);
            let path = t.eng.paths.midline_seed_csv.clone();
            std::fs::write(&path, bad_csv(nrows, bad_row, bad, tail)).unwrap();
            let _ = msgs();
            t.eng.seed_midline_history();
            let st = t.eng.st.borrow();
            assert_eq!(st.prem_hist.len(), rows, "case {nrows}/{bad_row}");
            assert_eq!(st.sell_hist.len(), rows);
            assert_eq!(st.prem_hist.back().copied(), Some(last));
            let m = msgs();
            assert_eq!(m.len(), 1, "{m:?}");
            let head = format!("midline seed from {} failed: ", path.display());
            let r = m[0].strip_prefix(&head).expect("warning");
            assert_eq!(r.len(), rlen, "{r}");
            assert!(r.starts_with(prefix), "{r}");
            assert!(r.ends_with(suffix), "{}", &r[r.len().saturating_sub(80)..]);
        });
    }
}

/// R-F-3b: the bad sequence straddles a chunk boundary (the lead byte is the last byte of a chunk): the
/// decoder buffers the lead, the NEXT chunk fails with data = lead + chunk, start 0. python3.12
/// (`seedbad3.py`, 600 rows, bytes spliced in at `off`).
#[test]
fn r_f_3b_midline_seed_bad_sequence_across_chunks() {
    for (off, ins, rows, last, rlen, prefix, suffix) in [
        (8191usize, &b"\xe2"[..], 257usize, (1_800_005_360.0, -7.25), 8523usize, "UnicodeDecodeError('utf-8', b'\\xe20,-4.250\\n1800005480", ", 0, 1, 'invalid continuation byte')"),
        (8190, &b"\xe2\x82"[..], 257, (1_800_005_360.0, -7.25), 8527, "UnicodeDecodeError('utf-8', b'\\xe2\\x8200,-4.250\\n", ", 0, 2, 'invalid continuation byte')"),
        (8192, &b"\xff"[..], 257, (1_800_005_360.0, -7.25), 8515, "UnicodeDecodeError('utf-8', b'\\xff,-4.250\\n18000054", ", 0, 1, 'invalid start byte')"),
        (16383, &b"\xf0\x9f"[..], 517, (1_800_020_960.0, -2.25), 2759, "UnicodeDecodeError('utf-8', b'\\xf0\\x9f50,-3.500,-4.250\\n", ",-4.250,-3.500,-4.250\\n', 0, 2, 'invalid continuation byte')"),
    ] {
        run(|| async {
            let t = make_engine_with(5.0, 4.0, 3.0, 0.0, |c| c.midline_window_h = 24.0);
            set_wall(1_800_030_000.0);
            let path = t.eng.paths.midline_seed_csv.clone();
            let mut d = bad_csv(600, usize::MAX, b"", b"");
            d.splice(off..off, ins.iter().copied());
            std::fs::write(&path, d).unwrap();
            let _ = msgs();
            t.eng.seed_midline_history();
            let st = t.eng.st.borrow();
            assert_eq!(st.prem_hist.len(), rows, "off {off}");
            assert_eq!(st.prem_hist.back().copied(), Some(last));
            let m = msgs();
            let head = format!("midline seed from {} failed: ", path.display());
            let r = m[0].strip_prefix(&head).expect("warning");
            assert_eq!(r.len(), rlen, "off {off}: {}", &r[..80]);
            assert!(r.starts_with(prefix), "{}", &r[..80]);
            assert!(r.ends_with(suffix), "{}", &r[r.len().saturating_sub(80)..]);
        });
    }
}

/// R-F-4: Python's `json.load` accepts the `NaN` / `Infinity` / `-Infinity` literals that `json.dump`
/// writes for non-finite floats. A lots file holding one is LOADED by Python (`[LOTS] loaded 1 lots (3)`);
/// the port called it unreadable and re-seeded the lots from the exchanges' entry prices (lot bookkeeping
/// diverged after a restart). python (`gen_init.py` case `{"side": 1, "lots": [[3.0, 1.0, 5]], "x": NaN}`,
/// pos 3.0) -> lots `[[3.0, 1.0, 5.0]]`; `-Infinity` hedge price -> `[[3.0, 1.0, -inf]]`.
#[test]
fn r_f_4_lots_json_nan_literals_load() {
    for (text, h) in [
        (r#"{"side": 1, "lots": [[3.0, 1.0, 5]], "x": NaN}"#, "5.0"),
        (r#"{"side": 1, "lots": [[3.0, 1.0, -Infinity]], "ts": Infinity}"#, "-inf"),
    ] {
        run(|| async {
            let t = make_engine(5.0, 4.0, 3.0);
            {
                let mut st = t.eng.st.borrow_mut();
                st.step = 0.1;
                st.min_base = 0.1;
                st.v[0].position = 3.0;
            }
            std::fs::write(&t.eng.paths.lots_read, text).unwrap();
            let _ = msgs();
            t.eng.lots_init().await;
            let st = t.eng.st.borrow();
            assert_eq!(st.lots.iter().map(lot_repr).collect::<Vec<_>>(), vec![serde_json::json!(["3.0", "1.0", h])], "{text}");
            assert_eq!(st.lots_side, 1);
            let m = msgs();
            assert_eq!(m, vec![format!("[LOTS] loaded 1 lots (3) from {}", t.eng.paths.lots_read.display())]);
        });
    }
}

/// R-F-5 (handoff A-numerics): CPython's `float()` / `int()` accept any Unicode decimal digit (category Nd)
/// and Unicode whitespace around the number: `float('١٢') == 12.0`, `float('\u{a0}12.5\u{2003}') == 12.5`,
/// `float('１２') == 12.0`. `pyfmt::py_float_parse` / `py_int_parse` reject them, so a seed row Python
/// keeps is skipped. Only reachable with a hand-edited minutes CSV (the recorder writes ASCII).
#[test]
fn r_f_5_py_float_parse_unicode_digits() {
    use entropy_arb_rs::pyfmt::{py_float_parse, py_int_parse};
    assert_eq!(py_float_parse("١٢"), Some(12.0));
    assert_eq!(py_float_parse("\u{a0}12.5\u{2003}"), Some(12.5));
    assert_eq!(py_float_parse("１２"), Some(12.0));
    assert_eq!(py_int_parse("١٧٩٩٩٩٠٠٠٠"), Some(1_799_990_000));
}

/// R-F-6: a blank FIRST line of the minutes CSV. `csv.DictReader` takes it as the header (`[]`), so every
/// row is a KeyError and nothing is seeded (python3.12: `[]`, then `[MIDLINE] seeded 0 minutes`). The port
/// skipped the blank line and used the next one as the header.
#[test]
fn r_f_6_midline_seed_blank_first_line_is_the_header() {
    run(|| async {
        let t = make_engine_with(5.0, 4.0, 3.0, 0.0, |c| c.midline_window_h = 24.0);
        let path = t.eng.paths.midline_seed_csv.clone();
        std::fs::write(&path, "\nminute_ts,premium_mean_bps,sell_edge_mean_bps,buy_edge_mean_bps\n1800000000,1.5,-3.5,-4.25\n").unwrap();
        let _ = msgs();
        t.eng.seed_midline_history();
        assert_eq!(t.eng.st.borrow().prem_hist.len(), 0);
        assert_eq!(msgs(), vec![format!("[MIDLINE] seeded 0 minutes from {}", path.display())]);
    })
}
