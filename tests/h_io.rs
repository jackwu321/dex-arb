//! [H] Parity tests for: risk, recorder, telemetry, shadow, main.
//! Port of tests.md §2.5 (test_risk.py), §2.7 (test_recorder.py), §2.8 (test_telemetry.py), plus the
//! shadow / mode-gate tests of DESIGN.md §10 (owner H). Golden CSV bytes were produced by
//! running the Python reference (`entropy_arb/recorder.py`, `telemetry.py`) on the same inputs.

#[allow(dead_code, unused_imports)]
#[path = "../src/main.rs"]
mod main_bin;

use clap::Parser;
use entropy_arb_rs::book::{OrderBook, Px, SharedBook};
use entropy_arb_rs::config::{self, EnvSource};
use entropy_arb_rs::csvw::CsvField;
use entropy_arb_rs::engine::{Engine, Lot, LotH, PathPlan, PendingRead, RunMode};
use entropy_arb_rs::recorder::{MinuteRecorder, HEADER};
use entropy_arb_rs::risk::*;
use entropy_arb_rs::shadow::{
    simulate_ioc, take_snapshot, MirrorConfig, MirrorOutcome, MirrorReason, MirrorSnapshot, ShadowVenue, SimParams, TradesCsvWatcher,
};
use entropy_arb_rs::sizing::Ledger;
use entropy_arb_rs::sync::{Event, NamedTask};
use entropy_arb_rs::telemetry::Telemetry;
use entropy_arb_rs::venue::{Leg, MarginSnap, NotifyFn, SendResult, TerminalInfo, Venue, VenueError, VenueId, VenueKind};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::rc::Rc;

// =============================================================================================
// helpers
// =============================================================================================

fn approx(a: f64, b: f64, tol: f64) {
    assert!((a - b).abs() <= tol, "{a} != {b} (tol {tol})");
}

fn tmpdir(name: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0);
    let d = std::env::temp_dir().join(format!("h_io_{name}_{}_{nanos}", std::process::id()));
    std::fs::create_dir_all(&d).expect("mkdir tmp");
    d
}

/// `book.apply_hl([[{"px": bid, "sz": bsz}], [{"px": ask, "sz": asz}]])` reduced to the state the readers use.
fn set_book(b: &mut OrderBook, bids: &[(f64, f64)], asks: &[(f64, f64)]) {
    b.bids = bids.iter().map(|(p, s)| (Px(*p), *s)).collect::<BTreeMap<_, _>>();
    b.asks = asks.iter().map(|(p, s)| (Px(*p), *s)).collect::<BTreeMap<_, _>>();
    b.ready = true;
    let now = entropy_arb_rs::clock::now();
    b.alive_ts = now;
    b.last_update_ts = now;
}

fn shared(bids: &[(f64, f64)], asks: &[(f64, f64)]) -> SharedBook {
    let b = OrderBook::shared();
    set_book(&mut b.borrow_mut(), bids, asks);
    b
}

fn hl_long(p: f64, e: f64) -> Leg {
    Leg { venue: "hl".into(), symbol: "DEF".into(), side: 1, qty: 1.0, mark: p, liq_px: None, equity: e, mmr: 0.10, liq_fee: 0.0 }
}

fn lighter_short(p: f64, e: f64) -> Leg {
    Leg { venue: "lighter".into(), symbol: "DEF".into(), side: -1, qty: 1.0, mark: p, liq_px: None, equity: e, mmr: 0.12, liq_fee: 0.0 }
}

// =============================================================================================
// risk.py (tests.md §2.5)
// =============================================================================================

#[test]
fn risk_model_liq_px_long_hl() {
    approx(model_liq_px(&hl_long(100.0, 20.0)).unwrap(), 88.8889, 1e-3);
}

#[test]
fn risk_model_liq_px_short_lighter() {
    approx(model_liq_px(&lighter_short(100.0, 20.0)).unwrap(), 107.1429, 1e-3);
}

#[test]
fn risk_liq_px_is_unchanged_by_the_move_itself() {
    approx(model_liq_px(&hl_long(95.0, 15.0)).unwrap(), 88.8889, 1e-3);
    approx(model_liq_px(&lighter_short(95.0, 25.0)).unwrap(), 107.1429, 1e-3);
}

#[test]
fn risk_signed_distance_direction_and_past_liq() {
    approx(signed_distance(1, Some(100.0), Some(88.8889)), 0.111111, 1e-3);
    approx(signed_distance(-1, Some(100.0), Some(107.1429)), 0.071429, 1e-3);
    assert!(signed_distance(1, Some(85.0), Some(88.8889)) < 0.0);
    assert!(signed_distance(-1, Some(110.0), Some(107.1429)) < 0.0);
}

#[test]
fn risk_distance_inf_without_liq_px_or_flat() {
    assert_eq!(signed_distance(1, Some(100.0), None), f64::INFINITY);
    assert_eq!(signed_distance(0, Some(100.0), Some(90.0)), f64::INFINITY);
    // truthiness: a 0.0 liq price is "missing"
    assert_eq!(signed_distance(1, Some(100.0), Some(0.0)), f64::INFINITY);
    assert_eq!(signed_distance(1, Some(0.0), Some(90.0)), f64::INFINITY);
}

#[test]
fn risk_topup_restores_target_at_open() {
    approx(topup_for_distance(&hl_long(100.0, 20.0), 0.15), 3.5, 1e-3);
}

#[test]
fn risk_topup_after_adverse_move() {
    let leg = hl_long(95.0, 15.0);
    approx(leg_distance(&leg), 0.06433, 1e-3);
    let need = topup_for_distance(&leg, 0.10);
    approx(need, 3.05, 1e-3);
    let fixed = hl_long(95.0, 15.0 + need);
    approx(model_liq_px(&fixed).unwrap(), 85.5, 1e-3);
}

#[test]
fn risk_topup_zero_when_safe() {
    assert_eq!(topup_for_distance(&lighter_short(95.0, 25.0), 0.10), 0.0);
}

#[test]
fn risk_loss_if_liquidated_fields() {
    let leg = Leg { liq_px: Some(107.1429), liq_fee: 0.01, ..lighter_short(100.0, 20.0) };
    let loss = loss_if_liquidated(&leg);
    approx(loss.at_risk, 20.0, 1e-3);
    approx(loss.maintenance_left, 12.857, 1e-2);
    approx(loss.fee, 1.0714, 1e-3);
}

#[test]
fn risk_pair_divergence_picks_min_leg_and_surviving_exposure() {
    let r = pair_divergence(&hl_long(95.0, 15.0), &lighter_short(95.0, 25.0));
    approx(r.distance, 0.06433, 1e-3);
    assert_eq!(r.dying_leg.as_deref(), Some("hl"));
    assert_eq!(r.surviving_side, -1);
    approx(r.surviving_notional, 95.0, 1e-3);
}

#[test]
fn risk_project_open_adds_initial_margin() {
    let flat = Leg { side: 0, qty: 0.0, mark: 0.0, equity: 0.0, ..hl_long(0.0, 0.0) };
    let leg = project_open(&flat, 1.0, 100.0, 5.0);
    assert_eq!((leg.side, leg.qty), (1, 1.0));
    approx(leg.equity, 20.0, 1e-3);
    approx(leg.liq_px.unwrap(), 88.8889, 1e-3);
    let bigger = project_open(&hl_long(95.0, 15.0), 1.0, 95.0, 5.0);
    approx(bigger.equity, 34.0, 1e-3);
    approx(leg_distance(&bigger), (95.0 - model_liq_px(&bigger).unwrap()) / 95.0, 1e-9);
    // PY-QUIRK: add_qty == 0 on a flat leg -> side -1
    assert_eq!(project_open(&flat, 0.0, 100.0, 5.0).side, -1);
    // CR-1: the projection drops an exchange liq price and uses the model
    let with_ex = Leg { liq_px: Some(1.0), ..hl_long(95.0, 15.0) };
    let p = project_open(&with_ex, 1.0, 95.0, 5.0);
    assert_eq!(p.liq_px, model_liq_px(&Leg { liq_px: None, ..p.clone() }));
}

#[test]
fn risk_venue_stress_moves_each_leg_against_itself() {
    let longs = vec![hl_long(100.0, 20.0), Leg { symbol: "GHI".into(), ..hl_long(100.0, 20.0) }];
    let st = venue_stress(&longs, &[("DEF".into(), 0.05), ("GHI".into(), 0.05)], 0.10, 1.0);
    approx(st.topup_sum, 6.10, 1e-3);
    approx(st.shortfall, 5.10, 1e-3);
    let st2 = venue_stress(&[lighter_short(100.0, 20.0)], &[("DEF".into(), 0.05)], 0.10, 0.0);
    approx(st2.topup_sum, 9.36, 1e-3);
    let st3 = venue_stress(&[lighter_short(100.0, 40.0)], &[("DEF".into(), 0.05)], 0.10, 0.0);
    approx(st3.topup_sum, 0.0, 1e-3);
}

#[test]
fn risk_stress_from_minutes_mult_and_floor() {
    let mut mids = vec![100.0; 60];
    mids.push(104.0);
    mids.extend(vec![100.0; 10]);
    approx(stress_from_minutes(&mids, 60, 1.5, 0.0), 0.06, 1e-3);
    approx(stress_from_minutes(&vec![100.0; 100], 60, 1.5, 0.05), 0.05, 1e-3);
}

#[test]
fn risk_hl_leg_parser() {
    let pos = serde_json::json!({"coin": "io:DEF", "szi": "-0.5", "positionValue": "1000.0",
        "liquidationPx": "2300.0", "marginUsed": "210.0", "unrealizedPnl": "-3.0", "maxLeverage": 6});
    let leg = hl_leg(&pos, "DEF", Some(false));
    assert_eq!((leg.side, leg.qty), (-1, 0.5));
    approx(leg.mark, 2000.0, 1e-3);
    approx(leg.mmr, 1.0 / 12.0, 1e-9);
    approx(leg.equity, 210.0, 1e-3);
    assert_eq!(leg.liq_px, Some(2300.0));
    approx(hl_leg(&pos, "DEF", Some(true)).equity, 207.0, 1e-3);
    // default = HL_ADD_UPNL (False)
    approx(hl_leg(&pos, "DEF", None).equity, 210.0, 1e-3);
    // "0.0" is a truthy string -> Some(0.0); a numeric 0 / null -> None
    let z = serde_json::json!({"szi": "1", "positionValue": "2", "liquidationPx": "0.0"});
    assert_eq!(hl_leg(&z, "X", None).liq_px, Some(0.0));
    let n = serde_json::json!({"szi": "1", "positionValue": "2", "liquidationPx": null});
    assert_eq!(hl_leg(&n, "X", None).liq_px, None);
    let flat = serde_json::json!({"szi": "0.0"});
    assert_eq!(hl_leg(&flat, "X", None).side, 0);
}

#[test]
fn risk_lighter_leg_parser() {
    let p = serde_json::json!({"symbol": "DEFUSD", "sign": -1, "position": "0.588",
        "position_value": "1233.8", "liquidation_price": "2264.4",
        "allocated_margin": "248.7", "unrealized_pnl": "8.72"});
    let leg = lighter_leg(&p, "DEF", 0.12, 0.01);
    assert_eq!(leg.side, -1);
    approx(leg.mark, 1233.8 / 0.588, 1e-9);
    approx(leg.equity, 257.42, 1e-3);
    approx(leg_distance(&leg), (2264.4 - leg.mark) / leg.mark, 1e-12);
    // sign 0 / missing -> long; liquidation_price "0" -> None
    let q = serde_json::json!({"sign": 0, "position": "1", "position_value": "2", "liquidation_price": "0"});
    let l = lighter_leg(&q, "X", 0.1, 0.0);
    assert_eq!(l.side, 1);
    assert_eq!(l.liq_px, None);
}

#[test]
fn risk_model_matches_live_snapshot_2026_10_13() {
    let cases = [
        ("hl", 1, 2046.0, 230.50, 1.0 / 12.0, 1804.3577, 0.588),
        ("hl", 1, 161.2, 27.92, 0.02, 156.4646, 3.55),
        ("hl", 1, 203.6, 49.20, 1.0 / 30.0, 184.1124, 1.92),
        ("lighter", -1, 2099.0, 257.04, 0.12, 2264.4157, 0.588),
        ("lighter", -1, 161.13, 93.59, 0.03, 182.0330, 3.55),
    ];
    for (venue, side, mark, eq, mmr, liq, q) in cases {
        let leg = Leg { venue: venue.into(), symbol: "X".into(), side, qty: q, mark, liq_px: None, equity: eq, mmr, liq_fee: 0.0 };
        assert!((model_liq_px(&leg).unwrap() / liq - 1.0).abs() < 2e-4, "{venue} {mark}");
    }
}

// =============================================================================================
// recorder.py (tests.md §2.7)
// =============================================================================================

const REC_GOLDEN: &str = "minute_ts,time_utc,entropy_bid,entropy_ask,hedge_bid,hedge_ask,premium_open_bps,premium_high_bps,premium_low_bps,premium_close_bps,premium_mean_bps,premium_std_bps,sell_edge_mean_bps,sell_edge_max_bps,buy_edge_mean_bps,buy_edge_max_bps,samples\r\n\
1699999980,2023-11-14T22:13:00Z,100.19,100.21,99.99,100.01,10.000,20.000,10.000,20.000,15.000,5.000,12.999,17.998,-16.970,-11.987,2\r\n\
1700000040,2023-11-14T22:14:00Z,100.09,100.11,99.99,100.01,10.000,10.000,10.000,10.000,10.000,0.000,7.999,7.999,-11.987,-11.987,1\r\n";

#[test]
fn recorder_minute_aggregation_and_rollover() {
    let (e, h) = (OrderBook::shared(), OrderBook::shared());
    let path = tmpdir("rec1").join("minutes.csv");
    let mut rec = MinuteRecorder::new(path.clone(), e.clone(), h.clone(), 1e9);
    let t0 = 1_700_000_000.0;
    set_book(&mut e.borrow_mut(), &[(100.09, 10.0)], &[(100.11, 10.0)]);
    set_book(&mut h.borrow_mut(), &[(99.99, 10.0)], &[(100.01, 10.0)]);
    rec.sample(Some(t0));
    set_book(&mut e.borrow_mut(), &[(100.19, 10.0)], &[(100.21, 10.0)]);
    rec.sample(Some(t0 + 10.0));
    set_book(&mut e.borrow_mut(), &[(100.09, 10.0)], &[(100.11, 10.0)]);
    rec.sample(Some(t0 + 45.0));
    assert_eq!(rec.rows_written.get(), 1, "minute 1 flushed by the first sample of minute 2");
    rec.close();
    assert_eq!(rec.rows_written.get(), 2);
    assert_eq!(std::fs::read_to_string(&path).unwrap(), REC_GOLDEN);
    assert_eq!(HEADER.join(","), REC_GOLDEN.lines().next().unwrap().trim_end());
}

#[test]
fn recorder_stale_books_are_skipped() {
    let (e, h) = (OrderBook::shared(), OrderBook::shared());
    let path = tmpdir("rec2").join("minutes.csv");
    let mut rec = MinuteRecorder::new(path.clone(), e.clone(), h.clone(), 1e9);
    rec.sample(Some(1_700_000_000.0));
    set_book(&mut e.borrow_mut(), &[(100.0, 10.0)], &[(100.02, 10.0)]);
    rec.sample(Some(1_700_000_001.0));
    rec.close();
    assert_eq!(rec.rows_written.get(), 0);
    assert!(!path.exists(), "no row, no file");
}

#[test]
fn recorder_append_keeps_single_header() {
    let (e, h) = (OrderBook::shared(), OrderBook::shared());
    let path = tmpdir("rec3").join("minutes.csv");
    set_book(&mut e.borrow_mut(), &[(100.0, 10.0)], &[(100.02, 10.0)]);
    set_book(&mut h.borrow_mut(), &[(100.0, 10.0)], &[(100.02, 10.0)]);
    for start in [1_700_000_000.0, 1_700_000_060.0] {
        let mut rec = MinuteRecorder::new(path.clone(), e.clone(), h.clone(), 1e9);
        rec.sample(Some(start));
        rec.close();
    }
    let text = std::fs::read_to_string(&path).unwrap();
    let lines: Vec<&str> = text.trim().lines().collect();
    assert_eq!(lines.len(), 3);
    assert!(lines[0].starts_with("minute_ts,"));
    // minute_ts is an integer string (consumers call int() on it)
    assert!(lines[1].split(',').next().unwrap().parse::<i64>().is_ok());
}

#[test]
fn recorder_rotates_a_file_with_an_old_header() {
    let (e, h) = (OrderBook::shared(), OrderBook::shared());
    let dir = tmpdir("rec4");
    let path = dir.join("minutes.csv");
    std::fs::write(&path, "old,header\r\n1,2\r\n").unwrap();
    set_book(&mut e.borrow_mut(), &[(100.0, 10.0)], &[(100.02, 10.0)]);
    set_book(&mut h.borrow_mut(), &[(100.0, 10.0)], &[(100.02, 10.0)]);
    let mut rec = MinuteRecorder::new(path.clone(), e, h, 1e9);
    rec.sample(Some(1_700_000_000.0));
    rec.close();
    assert_eq!(std::fs::read_to_string(dir.join("minutes.csv.old")).unwrap(), "old,header\r\n1,2\r\n");
    assert!(std::fs::read_to_string(&path).unwrap().starts_with("minute_ts,"));
}

#[test]
fn recorder_floordiv_matches_python() {
    use entropy_arb_rs::recorder::py_floordiv;
    assert_eq!(py_floordiv(1_700_000_000.0, 60.0), 28_333_333.0);
    assert_eq!(py_floordiv(1_700_000_040.0, 60.0), 28_333_334.0);
    assert_eq!(py_floordiv(-1.0, 60.0), -1.0);
    assert_eq!(py_floordiv(59.999_999_999_999_99, 60.0), 0.0);
}

// =============================================================================================
// telemetry.py (tests.md §2.8)
// =============================================================================================

fn tbook(bid: f64, ask: f64) -> OrderBook {
    let mut b = OrderBook::new();
    set_book(&mut b, &[(bid, 5.0)], &[(ask, 7.0)]);
    b
}

#[test]
fn telemetry_block_counts_each_second_once_and_flushes_per_minute() {
    let dir = tmpdir("tel1");
    let mut t = Telemetry::new(&dir, "TKN");
    let base = 1_800_000_000.0;
    for dt in [0.1, 0.5, 0.9, 1.2, 1.7] {
        t.block("sell_entropy", "persist", base + dt);
    }
    t.block("sell_entropy", "caps", base + 2.0);
    t.block("buy_entropy", "persist", base + 3.0);
    t.block("sell_entropy", "persist", base + 61.0);
    assert_eq!(
        std::fs::read_to_string(dir.join("blocks-TKN.csv")).unwrap(),
        "minute_ts,direction,reason,seconds\r\n1800000000,buy_entropy,persist,1\r\n1800000000,sell_entropy,caps,1\r\n1800000000,sell_entropy,persist,2\r\n"
    );
    t.close();
    let text = std::fs::read_to_string(dir.join("blocks-TKN.csv")).unwrap();
    assert!(text.ends_with("1800000060,sell_entropy,persist,1\r\n"), "{text}");
}

#[test]
fn telemetry_backwards_minute_quirk() {
    // PY-QUIRK risk-io §7.5: a stale `now` moves the minute back and flushes the newer minute's partial
    // counts (golden from the Python reference).
    let dir = tmpdir("tel_quirk");
    let mut t = Telemetry::new(&dir, "TKN");
    let base = 1_800_000_000.0;
    t.block("sell_entropy", "persist", base + 1.0);
    t.block("sell_entropy", "persist", base + 61.0);
    t.block("buy_entropy", "caps", base + 62.0);
    t.block("sell_entropy", "persist", base + 30.0);
    t.block("sell_entropy", "persist", base + 63.0);
    assert_eq!(
        std::fs::read_to_string(dir.join("blocks-TKN.csv")).unwrap(),
        "minute_ts,direction,reason,seconds\r\n1800000000,sell_entropy,persist,1\r\n1800000060,buy_entropy,caps,1\r\n1800000060,sell_entropy,persist,1\r\n1800000000,sell_entropy,persist,1\r\n"
    );
}

#[test]
fn telemetry_bbo_and_legs_rows() {
    let dir = tmpdir("tel2");
    let mut t = Telemetry::new(&dir, "TKN");
    t.bbo(&tbook(1.80, 1.81), &tbook(1.79, 1.82), Some(1_800_000_000.5));
    t.legs(vec![
        CsvField::Str("1".into()),
        CsvField::Str("sell_entropy".into()),
        CsvField::I(10),
        CsvField::F(1.8),
        CsvField::F(1.82),
        CsvField::F(1.79),
        CsvField::F(1.82),
        CsvField::I(900),
        CsvField::Str("filled".into()),
        CsvField::I(10),
        CsvField::F(1.8),
        CsvField::F(1.80),
        CsvField::F(1.83),
        CsvField::I(120),
        CsvField::Str("canceled-too-much-slippage".into()),
        CsvField::I(0),
        CsvField::None,
    ]);
    t.close();
    assert_eq!(
        std::fs::read_to_string(dir.join("bbo-TKN.csv")).unwrap(),
        "ts,e_bid,e_bid_sz,e_ask,e_ask_sz,h_bid,h_bid_sz,h_ask,h_ask_sz\r\n1800000000.500,1.8,5.0,1.81,7.0,1.79,5.0,1.82,7.0\r\n"
    );
    assert_eq!(
        std::fs::read_to_string(dir.join("legs-TKN.csv")).unwrap(),
        "ts,direction,qty,e_bound,h_bound,h_bid_at_send,h_ask_at_send,e_ms,e_status,e_filled,e_avg_px,h_bid_at_hedge,h_ask_at_hedge,h_ms,h_status,h_filled,h_avg_px\r\n\
1,sell_entropy,10,1.8,1.82,1.79,1.82,900,filled,10,1.8,1.8,1.83,120,canceled-too-much-slippage,0,\r\n"
    );
}

#[test]
fn telemetry_bbo_skips_an_empty_book() {
    let dir = tmpdir("tel3");
    let mut t = Telemetry::new(&dir, "TKN");
    t.bbo(&OrderBook::new(), &tbook(1.79, 1.82), None);
    assert_eq!(t.minute, None, "an empty side does not roll the minute");
    t.close();
    assert!(!dir.join("bbo-TKN.csv").exists());
}

// =============================================================================================
// simulate_ioc / ShadowVenue
// =============================================================================================

fn asks_book() -> OrderBook {
    let mut b = OrderBook::new();
    set_book(&mut b, &[(0.99, 4.0), (0.98, 6.0), (0.95, 10.0)], &[(1.00, 5.0), (1.01, 5.0), (1.03, 10.0)]);
    b
}

#[test]
fn sim_hl_buy_partial_and_full() {
    let b = asks_book();
    let r = simulate_ioc(&b, VenueKind::Hl, true, 8.0, 1.02, 1, None);
    assert_eq!(r.status, "filled");
    assert_eq!(r.filled_base, 8.0);
    approx(r.avg_px.unwrap(), (5.0 * 1.00 + 3.0 * 1.01) / 8.0, 1e-12);
    assert_eq!((r.err.clone(), r.unresolved, r.coi), (None, false, None));
    // IOC: a partial fill is "filled" on HL
    let r = simulate_ioc(&b, VenueKind::Hl, true, 12.0, 1.02, 1, None);
    assert_eq!((r.status.as_str(), r.filled_base), ("filled", 10.0));
    // nothing inside the limit
    let r = simulate_ioc(&b, VenueKind::Hl, true, 1.0, 0.995, 1, None);
    assert_eq!((r.status.as_str(), r.filled_base, r.avg_px), ("canceled", 0.0, None));
    // sell walks bids >= limit
    let r = simulate_ioc(&b, VenueKind::Hl, false, 7.0, 0.98, 1, Some(5));
    assert_eq!((r.status.as_str(), r.filled_base, r.coi), ("filled", 7.0, None));
    approx(r.avg_px.unwrap(), (4.0 * 0.99 + 3.0 * 0.98) / 7.0, 1e-12);
}

#[test]
fn sim_lighter_statuses_and_quantisation() {
    let b = asks_book();
    // 8.004 -> base_amount round(800.4) = 800 -> 8.0
    let r = simulate_ioc(&b, VenueKind::Lighter, true, 8.004, 1.02, 2, Some(77));
    assert_eq!((r.status.as_str(), r.filled_base, r.coi), ("filled", 8.0, Some(77)));
    // ties to even: 0.125 * 100 = 12.5 -> 12 -> 0.12
    let r = simulate_ioc(&b, VenueKind::Lighter, true, 0.125, 1.02, 2, Some(1));
    assert_eq!(r.filled_base, 0.12);
    // short with deeper levels beyond the limit
    let r = simulate_ioc(&b, VenueKind::Lighter, true, 12.0, 1.02, 2, Some(2));
    assert_eq!((r.status.as_str(), r.filled_base), ("canceled-too-much-slippage", 10.0));
    // side exhausted inside the limit
    let r = simulate_ioc(&b, VenueKind::Lighter, true, 30.0, 1.05, 2, Some(3));
    assert_eq!((r.status.as_str(), r.filled_base), ("canceled-not-enough-liquidity", 20.0));
    approx(r.avg_px.unwrap(), (5.0 * 1.00 + 5.0 * 1.01 + 10.0 * 1.03) / 20.0, 1e-12);
    // nothing fills: avg None
    let r = simulate_ioc(&b, VenueKind::Lighter, false, 1.0, 1.0, 2, Some(4));
    assert_eq!((r.status.as_str(), r.filled_base, r.avg_px), ("canceled-too-much-slippage", 0.0, None));
}

/// A venue whose WRITE methods panic: the shadow wrapper must never forward them.
struct StubVenue {
    id: VenueId,
    kind: VenueKind,
    name: &'static str,
    book: SharedBook,
    pos: Cell<f64>,
    reads: Cell<u32>,
    /// `Some(free)` -> `fetch_margin` returns a flat snapshot with this free collateral (default None)
    margin_free: Cell<Option<f64>>,
}

impl StubVenue {
    fn new(id: VenueId, kind: VenueKind, name: &'static str, book: SharedBook, pos: f64) -> Rc<StubVenue> {
        Rc::new(StubVenue { id, kind, name, book, pos: Cell::new(pos), reads: Cell::new(0), margin_free: Cell::new(None) })
    }
}

#[async_trait::async_trait(?Send)]
impl Venue for StubVenue {
    fn id(&self) -> VenueId {
        self.id
    }
    fn name(&self) -> &str {
        self.name
    }
    fn kind(&self) -> VenueKind {
        self.kind
    }
    fn symbol(&self) -> &str {
        "TKN"
    }
    fn fee_bps(&self) -> f64 {
        0.0
    }
    fn orders_per_min(&self) -> u32 {
        60
    }
    fn conf_cap_usd(&self) -> f64 {
        2450.0
    }
    fn size_decimals(&self) -> u32 {
        if self.kind == VenueKind::Lighter {
            2
        } else {
            1
        }
    }
    fn min_base(&self) -> f64 {
        0.1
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
        panic!("init_signer forwarded in SHADOW")
    }
    async fn verify_identity(&self) -> Result<(), VenueError> {
        panic!("verify_identity forwarded in SHADOW")
    }
    async fn set_leverage(&self, _lev: u32) -> Result<(), VenueError> {
        panic!("set_leverage forwarded in SHADOW")
    }
    fn leverage_pending(&self) -> Option<u32> {
        None
    }
    fn start_tasks(&self, _feed_stop: Rc<Event>, _notify: NotifyFn, live: bool) -> Vec<NamedTask> {
        assert!(!live, "the shadow must never start the authenticated account stream");
        Vec::new()
    }
    fn ready_to_trade(&self) -> bool {
        false
    }
    fn px_round(&self, px: f64, _round_up: bool) -> f64 {
        px
    }
    async fn send_taker(&self, _b: bool, _q: f64, _l: f64, _r: bool) -> Result<SendResult, VenueError> {
        panic!("send_taker forwarded in SHADOW")
    }
    async fn fetch_position(&self) -> Result<f64, VenueError> {
        self.reads.set(self.reads.get() + 1);
        Ok(self.pos.get())
    }
    async fn fetch_margin(&self) -> Result<Option<MarginSnap>, VenueError> {
        Ok(self.margin_free.get().map(|free| MarginSnap { leg: Leg::flat("hl", "TKN", 0.05, 0.0), free, equity: free, ts: 1.0 }))
    }
    async fn fetch_equity(&self) -> Result<Option<(f64, Option<f64>)>, VenueError> {
        Ok(self.margin_free.get().map(|f| (f, Some(f))))
    }
    async fn add_isolated_margin(&self, _usd: f64) -> Result<(), VenueError> {
        panic!("add_isolated_margin forwarded in SHADOW")
    }
    async fn entry_px(&self) -> Result<Option<f64>, VenueError> {
        Ok(None)
    }
    fn late_settlement(&self, _coi: i64) -> Option<TerminalInfo> {
        Some(TerminalInfo { status: "filled".into(), filled_base: 1.0, filled_quote: 1.0, avg_px: Some(1.0) })
    }
    async fn warm_http(&self) {}
    async fn close(&self) {}
}

#[tokio::test(flavor = "current_thread")]
async fn shadow_venue_intercepts_every_write() {
    let book = shared(&[(0.99, 4.0)], &[(1.00, 5.0), (1.01, 5.0)]);
    let inner = StubVenue::new(VenueId::Hedge, VenueKind::Lighter, "LIGHTER", book, 0.0);
    let v = ShadowVenue::wrap(inner.clone(), SimParams::default());
    v.init_signer().unwrap();
    v.verify_identity().await.unwrap();
    v.set_leverage(3).await.unwrap();
    v.add_isolated_margin(12.34).await.unwrap();
    assert!(v.ready_to_trade());
    assert!(v.late_settlement(1).is_none());
    assert!(v.start_tasks(Event::new(), Rc::new(|_| {}), true).is_empty());
    let r1 = v.send_taker(true, 7.0, 1.01, false).await.unwrap();
    assert_eq!((r1.status.as_str(), r1.filled_base), ("filled", 7.0));
    let r2 = v.send_taker(false, 1.0, 0.99, true).await.unwrap();
    let (c1, c2) = (r1.coi.unwrap(), r2.coi.unwrap());
    assert_eq!(c2, c1 + 1, "ms-based counter, +1 per send");
    assert!(c1 > 1_600_000_000_000, "seeded from the wall clock in ms");
    // reads are forwarded
    assert_eq!(v.fetch_position().await.unwrap(), 0.0);
    assert_eq!(inner.reads.get(), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn shadow_virtual_equity_replaces_dummy_account_collateral() {
    let book = shared(&[(0.99, 4.0)], &[(1.00, 5.0)]);
    let inner = StubVenue::new(VenueId::Entropy, VenueKind::Hl, "XYZ", book, 0.0);
    inner.margin_free.set(Some(2.0)); // the dummy 0x..01 address holds ~$2
    let real = ShadowVenue::wrap(inner.clone(), SimParams::default());
    assert_eq!(real.fetch_margin().await.unwrap().unwrap().free, 2.0, "unset: forwarded unchanged");
    assert_eq!(real.fetch_equity().await.unwrap(), Some((2.0, Some(2.0))));
    let sim = SimParams { virtual_equity_usd: Some(500.0), ..SimParams::default() };
    let v = ShadowVenue::wrap(inner.clone(), sim);
    let m = v.fetch_margin().await.unwrap().unwrap();
    assert_eq!((m.free, m.equity), (500.0, 500.0));
    assert_eq!((m.leg.side, m.leg.mmr), (0, 0.05), "the real leg (mmr) is kept");
    assert_eq!(v.fetch_equity().await.unwrap(), Some((500.0, Some(500.0))));
    inner.margin_free.set(None);
    assert!(v.fetch_margin().await.unwrap().is_none(), "no snapshot (no query address) stays none");
}

#[test]
fn trades_csv_watcher_detects_appends() {
    let dir = tmpdir("watch");
    let p = dir.join("trades-TKN.csv");
    let mut w = TradesCsvWatcher::new(p.clone());
    assert!(!w.poll(), "first poll only records (missing = 0)");
    std::fs::write(&p, "ts,direction\r\n").unwrap();
    assert!(w.poll(), "creation is a change");
    assert!(!w.poll());
    std::fs::write(&p, "ts,direction\r\n1,sell_entropy\r\n").unwrap();
    assert!(w.poll());
    assert!(!w.poll());
}

// =============================================================================================
// PathPlan::assert_shadow_safe, mode gate
// =============================================================================================

fn plan(log_dir: &Path, live_dir: &Path) -> PathPlan {
    PathPlan {
        mode: RunMode::Shadow,
        log_dir: log_dir.to_path_buf(),
        live_dir: live_dir.to_path_buf(),
        trades_csv: log_dir.join("trades-rs-TKN.csv"),
        trades_latency_cols: true,
        lots_write: log_dir.join("lots-TKN.json"),
        lots_read: live_dir.join("logs/lots-TKN.json"),
        ll_trades_csv: log_dir.join("ll-trades-rs-TKN.csv"),
        ll_events_csv: log_dir.join("ll-events-TKN.csv"),
        ll_state_json: log_dir.join("ll-state-TKN.json"),
        ledger: Ledger { claim_path: log_dir.join("margin_claims.json"), read_path: live_dir.join("logs/margin_claims.json"), read_locks: false },
        recorder_csv: log_dir.join("minutes-L-TKN.csv"),
        midline_seed_csv: live_dir.join("logs/minutes-L-TKN.csv"),
        telemetry_dir: log_dir.to_path_buf(),
        weights_file: live_dir.join("weights.yaml"),
        engine_log: Some(log_dir.join("engine-rs-TKN.log")),
        live_trades_csv: Some(live_dir.join("logs/trades-TKN.csv")),
        live_lots_json: Some(live_dir.join("logs/lots-TKN.json")),
        live_console_log: Some(live_dir.join("logs/console-TKN.log")),
    }
}

#[test]
fn shadow_safe_accepts_the_default_layout() {
    let p = plan(Path::new("/opt/bot-tkn-rs/logs"), Path::new("/opt/bot-tkn"));
    p.assert_shadow_safe().unwrap();
}

#[test]
fn shadow_safe_refuses_escapes() {
    let (l, live) = (Path::new("/opt/bot-tkn-rs/logs"), Path::new("/opt/bot-tkn"));
    // log dir inside the live bot dir
    assert!(plan(Path::new("/opt/bot-tkn/logs-rs"), live).assert_shadow_safe().is_err());
    assert!(plan(Path::new("/opt/bot-tkn-rs/../bot-tkn/x"), live).assert_shadow_safe().is_err());
    // a write path outside the log dir
    let mut p = plan(l, live);
    p.lots_write = live.join("logs/lots-TKN.json");
    assert!(p.assert_shadow_safe().is_err());
    let mut p = plan(l, live);
    p.ledger.claim_path = live.join("logs/margin_claims.json");
    assert!(p.assert_shadow_safe().is_err());
    // a console-*.log output
    let mut p = plan(l, live);
    p.engine_log = Some(l.join("console-TKN.log"));
    assert!(p.assert_shadow_safe().is_err());
    // the latency columns are mandatory in SHADOW
    let mut p = plan(l, live);
    p.trades_latency_cols = false;
    assert!(p.assert_shadow_safe().is_err());
}

fn cli(args: &[&str]) -> main_bin::Cli {
    let mut v = vec!["entropy-arb-rs", "--symbol", "TKN", "--hedge", "lighter"];
    v.extend_from_slice(args);
    main_bin::Cli::try_parse_from(v).expect("cli parse")
}

#[test]
fn mode_gate() {
    use main_bin::mode_from_cli;
    let addr = "0x00000000000000000000000000000000000000aa";
    // default = SHADOW, needs the read identity
    assert!(mode_from_cli(&cli(&[])).is_err());
    assert!(mode_from_cli(&cli(&["--hl-address", addr])).is_err());
    assert_eq!(mode_from_cli(&cli(&["--hl-address", addr, "--lighter-account-index", "7"])), Ok(RunMode::Shadow));
    assert_eq!(mode_from_cli(&cli(&["--shadow", "--hl-address", addr, "--lighter-account-index", "7"])), Ok(RunMode::Shadow));
    assert!(mode_from_cli(&cli(&["--hl-address", "0x12", "--lighter-account-index", "7"])).is_err());
    // LIVE needs BOTH flags
    assert!(mode_from_cli(&cli(&["--live"])).is_err());
    assert!(mode_from_cli(&cli(&["--i-understand-real-money"])).is_err());
    assert_eq!(mode_from_cli(&cli(&["--live", "--i-understand-real-money"])), Ok(RunMode::Live));
    // --shadow and --live conflict at parse time
    assert!(main_bin::Cli::try_parse_from(["x", "--symbol", "TKN", "--hedge", "lighter", "--shadow", "--live"]).is_err());
    // record-only reads no account
    assert_eq!(mode_from_cli(&cli(&["--record-only"])), Ok(RunMode::Shadow));
    // Python flags are accepted
    let c = cli(&["--no-dashboard", "--config", "config-TKN.yaml", "--hl-address", addr, "--lighter-account-index", "7"]);
    assert_eq!(c.config, PathBuf::from("config-TKN.yaml"));
    assert_eq!(c.log_dir, PathBuf::from("/opt/bot-tkn-rs/logs"));
    assert_eq!(c.live_dir, PathBuf::from("/opt/bot-tkn"));
    assert!(main_bin::Cli::try_parse_from(["x", "--symbol", "TKN", "--hedge", "nope"]).is_err());
    // signer dir
    let c = cli(&["--signer-dir", "/opt/signers"]);
    assert_eq!(main_bin::signer_path(&c), Path::new("/opt/signers").join(main_bin::signer_file_name()));
}

// =============================================================================================
// Engine-level shadow wiring: mirror + never writing outside --log-dir
// =============================================================================================

const LIVE_LOTS: &str = r#"{"side": 1, "lots": [[60.0, -21.3, 1.5432], [40.0, -20.5, 1.5440]], "ts": 1762300000.0}"#;

/// A live bot directory as on the box (config, weights, logs/*) in a temp root.
fn make_live_dir(root: &Path) -> PathBuf {
    let live = root.join("bot-tkn");
    std::fs::create_dir_all(live.join("logs")).unwrap();
    let repo_cfg = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/example/config-TKN.yaml");
    std::fs::copy(&repo_cfg, live.join("config-TKN.yaml")).expect("copy config-TKN.yaml");
    std::fs::write(live.join("weights.yaml"), "weights: {TKN: 0.833}\nbuffer_hl: 20\nbuffer_lighter: 20\n").unwrap();
    std::fs::write(live.join("logs/lots-TKN.json"), LIVE_LOTS).unwrap();
    std::fs::write(live.join("logs/trades-TKN.csv"), "ts,direction\r\n").unwrap();
    std::fs::write(live.join("logs/minutes-L-TKN.csv"), format!("{}\r\n", HEADER.join(","))).unwrap();
    std::fs::write(live.join("logs/margin_claims.json"), "[]").unwrap();
    std::fs::write(live.join("logs/console-TKN.log"), "").unwrap();
    live
}

/// (relative path, len, mtime) of every file below `dir`.
fn tree(dir: &Path) -> Vec<(PathBuf, u64, std::time::SystemTime)> {
    fn walk(base: &Path, d: &Path, out: &mut Vec<(PathBuf, u64, std::time::SystemTime)>) {
        let Ok(rd) = std::fs::read_dir(d) else { return };
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() {
                walk(base, &p, out);
            } else if let Ok(m) = e.metadata() {
                out.push((p.strip_prefix(base).unwrap().to_path_buf(), m.len(), m.modified().unwrap()));
            }
        }
    }
    let mut out = Vec::new();
    walk(dir, dir, &mut out);
    out.sort();
    out
}

struct Rig {
    eng: Rc<Engine>,
    e: Rc<StubVenue>,
    h: Rc<StubVenue>,
    live: PathBuf,
    logs: PathBuf,
}

fn rig(name: &str) -> (PathBuf, Rig) {
    let root = tmpdir(name);
    let live = make_live_dir(&root);
    let logs = root.join("bot-tkn-rs").join("logs");
    let mut cfg = config::load_config(&live.join("config-TKN.yaml"), &EnvSource::None, "TKN", "lighter").expect("load config-TKN.yaml");
    config::inject_read_identity(&mut cfg, "0x00000000000000000000000000000000000000aa", 7);
    let paths = PathPlan::for_mode(RunMode::Shadow, &cfg, &live, &logs).expect("shadow plan");
    std::fs::create_dir_all(&logs).unwrap();
    paths.assert_shadow_safe().unwrap();
    let e = StubVenue::new(VenueId::Entropy, VenueKind::Hl, "ENTROPY", shared(&[(1.53, 100.0)], &[(1.55, 100.0)]), 100.0);
    let h = StubVenue::new(VenueId::Hedge, VenueKind::Lighter, "LIGHTER", shared(&[(1.54, 100.0)], &[(1.56, 100.0)]), -100.0);
    let (we, wh) = (ShadowVenue::wrap(e.clone(), SimParams::default()), ShadowVenue::wrap(h.clone(), SimParams::default()));
    let eng = Engine::new(cfg, RunMode::Shadow, paths, we, wh).unwrap_or_else(|e| panic!("engine: {e:?}"));
    (root, Rig { eng, e, h, live, logs })
}

fn snap(positions: [f64; 2], lots: bool, seq: u64) -> MirrorSnapshot {
    MirrorSnapshot {
        reason: MirrorReason::LiveTrade,
        positions,
        lots: if lots { Some(entropy_arb_rs::engine::lots::parse_lots_json(LIVE_LOTS).unwrap()) } else { None },
        seq_at_start: seq,
    }
}

#[test]
fn mirror_apply_busy_raced_applied() {
    let (_root, r) = rig("mirror");
    let eng = &r.eng;
    // busy: a venue lock is held
    {
        let g = eng.lock(VenueId::Hedge).try_acquire().expect("free lock");
        assert_eq!(eng.mirror_apply(&snap([100.0, -100.0], true, 0)), MirrorOutcome::Busy);
        drop(g);
    }
    // raced: an execution started while the snapshot was read
    eng.st.borrow_mut().exec_seq = 1;
    assert_eq!(eng.mirror_apply(&snap([100.0, -100.0], true, 0)), MirrorOutcome::Raced);
    // applied: positions (cash like a reconcile adoption), lots, reconcile_pending cleared
    {
        let mut st = eng.st.borrow_mut();
        st.v[0].position = 90.0;
        st.v[1].position = -100.0;
        st.v[0].cash = 0.0;
        st.reconcile_pending[1] = Some(PendingRead { chain: -90.0, first_seen: 1.0, last_traded_ts: 0.0 });
    }
    assert_eq!(eng.mirror_apply(&snap([100.0, -100.0], true, 1)), MirrorOutcome::Applied);
    let st = eng.st.borrow();
    assert_eq!(st.v[0].position, 100.0);
    assert_eq!(st.v[1].position, -100.0);
    approx(st.v[0].cash, -(10.0 * 1.54), 1e-12); // delta 10 at the Entropy mid (1.53+1.55)/2
    assert_eq!(st.v[1].cash, 0.0);
    assert_eq!(st.reconcile_pending, [None, None]);
    assert_eq!(st.lots_side, 1);
    assert_eq!(st.lots, vec![Lot { qty: 60.0, prem: -21.3, h: LotH::Px(1.5432) }, Lot { qty: 40.0, prem: -20.5, h: LotH::Px(1.544) }]);
    drop(st);
    // saved to the SHADOW lots file, never the live one
    assert!(r.logs.join("lots-TKN.json").exists());
    assert_eq!(std::fs::read_to_string(r.live.join("logs/lots-TKN.json")).unwrap(), LIVE_LOTS);
    // unreadable live lots: positions still applied, lots kept
    assert_eq!(eng.mirror_apply(&snap([50.0, -50.0], false, 1)), MirrorOutcome::Applied);
    assert_eq!(eng.position(VenueId::Entropy), 50.0);
    assert_eq!(eng.st.borrow().lots.len(), 2);
}

#[tokio::test(flavor = "current_thread")]
async fn mirror_snapshot_reads_public_positions_and_live_lots() {
    let (_root, r) = rig("snapshot");
    r.e.pos.set(120.0);
    r.h.pos.set(-118.0);
    let cfg = MirrorConfig::new(r.live.join("logs/trades-TKN.csv"), r.live.join("logs/lots-TKN.json"));
    let s = take_snapshot(&r.eng, MirrorReason::Periodic, &cfg).await.unwrap();
    assert_eq!(s.positions, [120.0, -118.0]);
    assert_eq!(s.lots.as_ref().map(|l| l.lots.len()), Some(2));
    assert_eq!(s.seq_at_start, r.eng.st.borrow().exec_seq);
    assert_eq!((r.e.reads.get(), r.h.reads.get()), (1, 1));
}

#[tokio::test(flavor = "current_thread")]
async fn shadow_never_writes_outside_log_dir() {
    let (root, r) = rig("nowrite");
    let before_live = tree(&r.live);
    let eng = &r.eng;
    let p = eng.paths.clone();
    // every exchange write goes through the wrapper (the stub panics if one is forwarded)
    for id in VenueId::ALL {
        let v = eng.v(id);
        v.init_signer().unwrap();
        v.verify_identity().await.unwrap();
        v.set_leverage(3).await.unwrap();
        v.add_isolated_margin(5.0).await.unwrap();
        let res = v.send_taker(true, 10.0, 2.0, false).await.unwrap();
        assert_eq!(res.status, "filled");
        assert!(v.start_tasks(Rc::clone(&eng.feed_stop), eng.notify_fn(), true).is_empty());
    }
    // mirror (reads the live lots, saves the shadow lots)
    let cfg = MirrorConfig::new(p.live_trades_csv.clone().unwrap(), p.live_lots_json.clone().unwrap());
    let s = take_snapshot(eng, MirrorReason::LiveTrade, &cfg).await.unwrap();
    assert_eq!(eng.mirror_apply(&s), MirrorOutcome::Applied);
    eng.lots_save();
    // recorder + telemetry on the plan's paths
    let mut rec = MinuteRecorder::new(p.recorder_csv.clone(), eng.entropy().book(), eng.hedge().book(), 1e9);
    rec.sample(Some(1_800_000_000.0));
    rec.close();
    let mut t = Telemetry::new(&p.telemetry_dir, "TKN");
    t.bbo(&eng.entropy().book().borrow(), &eng.hedge().book().borrow(), Some(1_800_000_000.0));
    t.block("sell_entropy", "caps", 1_800_000_000.0);
    t.legs(vec![CsvField::Str("1".into())]);
    t.close();
    // ledger claim to the shadow's own file
    entropy_arb_rs::sizing::claim(&p.ledger.claim_path, "TKN", "entropy", 10.0, None, 10.0).unwrap();

    // the live directory is byte-for-byte untouched
    assert_eq!(tree(&r.live), before_live, "live dir changed");
    // nothing new next to the two directories
    let mut top: Vec<String> = std::fs::read_dir(&root).unwrap().flatten().map(|e| e.file_name().to_string_lossy().to_string()).collect();
    top.sort();
    assert_eq!(top, vec!["bot-tkn".to_string(), "bot-tkn-rs".to_string()]);
    let rs_top: Vec<String> = std::fs::read_dir(root.join("bot-tkn-rs")).unwrap().flatten().map(|e| e.file_name().to_string_lossy().to_string()).collect();
    assert_eq!(rs_top, vec!["logs".to_string()]);
    // every shadow file is inside --log-dir and none is a console-*.log
    for (rel, _, _) in tree(&r.logs) {
        let name = rel.file_name().unwrap().to_string_lossy().to_string();
        assert!(!(name.starts_with("console-") && name.ends_with(".log")), "{name}");
    }
    for f in ["lots-TKN.json", "minutes-L-TKN.csv", "bbo-TKN.csv", "blocks-TKN.csv", "legs-TKN.csv", "margin_claims.json"] {
        assert!(r.logs.join(f).exists(), "{f} not written to the log dir");
    }
}

#[test]
fn telemetry_write_failure_is_dropped_and_warned_once() {
    let dir = tmpdir("telemetry-fail");
    let blocker = dir.join("not-a-dir");
    std::fs::write(&blocker, b"x").unwrap(); // a FILE where the log dir should be: every open fails
    entropy_arb_rs::logfmt::capture_start();
    let mut t = Telemetry::new(&blocker, "TKN");
    t.legs(vec![CsvField::I(1)]);
    t.legs(vec![CsvField::I(2)]);
    let msgs = entropy_arb_rs::logfmt::capture_take_msgs();
    entropy_arb_rs::logfmt::capture_stop();
    let warns: Vec<&String> = msgs.iter().filter(|m| m.contains("[TELEMETRY] legs-TKN.csv not written, rows dropped: ")).collect();
    assert_eq!(warns.len(), 1, "{msgs:?}");
    assert!(!t.legs_csv.is_open());
}
