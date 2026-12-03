//! [C] Parity tests for `book.rs` and `feeds/` (DESIGN.md §10, owner C).
//!
//! * tests.md §2.1: test_book.py :28 :35 :45 :54 :63 :70 :80; test_engine.py :190 :204;
//!   test_review_group3.py :197.
//! * Golden vectors: TKN-shaped books run through the Python reference `entropy_arb/book.py`
//!   (values printed with `repr`, compared with `pyfmt::repr_f64`, i.e. bit-exact).
//! * New: book quirks (clear(), bbo overlay, stale filter, partial applies, history maxlen), `_chan_id`,
//!   backoff, HL `_on_frame`, HL/Lighter `run` loops against a scripted fake `WsTransport`, and a replay of
//!   recorded-looking frames.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::rc::Rc;

use async_trait::async_trait;
use entropy_arb_rs::book::{crossable_base, floor_step, plan_arb, walk_depth, OrderBook, PlanParams, PlanReason, RawLevel, Side, TOP_HIST_MAX};
use entropy_arb_rs::clock::{self, TestClock};
use entropy_arb_rs::feeds::hl::HlBookFeed;
use entropy_arb_rs::feeds::lighter::{LighterBookFeed, NonceVal};
use entropy_arb_rs::feeds::{chan_id, Backoff, FeedError, SharedConnector, WsConnector, WsRecv, WsTransport};
use entropy_arb_rs::logfmt;
use entropy_arb_rs::pyfmt::repr_f64;
use entropy_arb_rs::sync::Event;
use entropy_arb_rs::venue::{FrameStamp, NotifyFn, VenueId};
use serde_json::json;

// =============================================================================================
// helpers
// =============================================================================================

fn lv(px: &str, sz: &str) -> RawLevel {
    RawLevel::new(px, sz)
}

fn levels(v: &[(&str, &str)]) -> Vec<RawLevel> {
    v.iter().map(|(p, s)| lv(p, s)).collect()
}

/// `test_book.make_book`: `apply_hl` with `str(p)`, `str(s)` levels and ex_ts 0.
fn make_book(bids: &[(&str, &str)], asks: &[(&str, &str)]) -> OrderBook {
    let mut b = OrderBook::new();
    b.apply_hl(&levels(bids), &levels(asks), 0).expect("apply_hl");
    b
}

/// `test_book.common(**over)`.
fn common() -> PlanParams {
    PlanParams {
        threshold_bps: 0.0,
        buy_fee_bps: 0.0,
        sell_fee_bps: 0.0,
        take_fraction: 1.0,
        cap_notional: 1e9,
        min_base: 0.0,
        min_notional: 0.0,
        size_step: 1e-4,
    }
}

fn approx(a: f64, b: f64, tol: f64) {
    assert!((a - b).abs() <= tol, "{a} vs {b} (tol {tol})");
}

/// Paused-runtime test clock at wall time `t`.
fn install_clock(t: f64) -> Rc<TestClock> {
    let c = TestClock::new(t);
    clock::set_clock(c.clone());
    c
}

// =============================================================================================
// test_book.py
// =============================================================================================

#[test]
fn test_no_edge_below_threshold() {
    // test_book.py:28
    let buy = make_book(&[("99.9", "10")], &[("100.0", "10")]);
    let sell = make_book(&[("100.05", "10")], &[("100.2", "10")]);
    let (plan, reason) = plan_arb(&buy, &sell, &PlanParams { threshold_bps: 6.0, ..common() });
    assert!(plan.is_none());
    assert_eq!(reason, PlanReason::NoEdge);
    assert_eq!(reason.as_str(), "no_edge");
}

#[test]
fn test_edge_above_threshold() {
    // test_book.py:35
    let buy = make_book(&[("99.9", "10")], &[("100.0", "10")]);
    let sell = make_book(&[("100.05", "10")], &[("100.2", "10")]);
    let (plan, reason) = plan_arb(&buy, &sell, &PlanParams { threshold_bps: 4.0, ..common() });
    assert_eq!(reason, PlanReason::Ok);
    let plan = plan.expect("plan");
    approx(plan.qty, 10.0, 1e-9);
    approx(plan.top_premium_bps, 5.0, 0.01);
    assert!(plan.exp_edge_usd() > 0.0);
}

#[test]
fn test_fees_kill_marginal_edge() {
    // test_book.py:45
    let buy = make_book(&[("99.9", "10")], &[("100.0", "10")]);
    let sell = make_book(&[("100.05", "10")], &[("100.2", "10")]);
    let (plan, reason) = plan_arb(&buy, &sell, &PlanParams { buy_fee_bps: 3.0, sell_fee_bps: 3.0, ..common() });
    assert!(plan.is_none());
    assert_eq!(reason, PlanReason::NoEdge);
}

#[test]
fn test_take_fraction_and_cap() {
    // test_book.py:54
    let buy = make_book(&[("99.9", "100")], &[("100.0", "100")]);
    let sell = make_book(&[("100.5", "100")], &[("100.6", "100")]);
    let (plan, reason) = plan_arb(&buy, &sell, &PlanParams { take_fraction: 0.5, ..common() });
    assert_eq!(reason, PlanReason::Ok);
    approx(plan.expect("plan").qty, 50.0, 1e-9);
    let (plan, reason) = plan_arb(&buy, &sell, &PlanParams { cap_notional: 1000.0, ..common() });
    assert_eq!(reason, PlanReason::Ok);
    approx(plan.expect("plan").qty, 10.0, 1e-6);
}

#[test]
fn test_min_notional() {
    // test_book.py:63
    let buy = make_book(&[("99.9", "0.05")], &[("100.0", "0.05")]);
    let sell = make_book(&[("100.5", "0.05")], &[("100.6", "0.05")]);
    let (plan, reason) = plan_arb(&buy, &sell, &PlanParams { min_notional: 10.0, ..common() });
    assert!(plan.is_none());
    assert_eq!(reason, PlanReason::BelowMinNotional);
    assert!(reason.edge_present(), "H12: below-min counts as edge present");
}

#[test]
fn test_marginal_slice_respects_threshold() {
    // test_book.py:70
    let buy = make_book(&[("99.9", "5")], &[("100.0", "5"), ("100.08", "5")]);
    let sell = make_book(&[("100.1", "20")], &[("100.3", "20")]);
    let (plan, reason) = plan_arb(&buy, &sell, &PlanParams { threshold_bps: 3.0, ..common() });
    assert_eq!(reason, PlanReason::Ok);
    approx(plan.expect("plan").q_max, 5.0, 1e-9);
}

#[test]
fn test_lighter_diff_maintenance() {
    // test_book.py:80
    let mut b = make_book(&[("99.0", "5")], &[("100.0", "2"), ("100.1", "3")]);
    b.apply_lighter(Some(&levels(&[("99.1", "1")])), Some(&levels(&[("100.0", "0")])), false).expect("diff");
    assert_eq!(b.best_ask(), Some(100.1));
    assert_eq!(b.best_bid(), Some(99.1));
    b.apply_lighter(Some(&levels(&[("98.9", "1")])), Some(&levels(&[("100.2", "3")])), true).expect("snap");
    assert_eq!(b.best_bid(), Some(98.9));
    assert_eq!(b.best_ask(), Some(100.2));
    // same through the JSON path (what the feed uses)
    let mut j = make_book(&[("99.0", "5")], &[("100.0", "2"), ("100.1", "3")]);
    j.apply_lighter_json(&json!({"bids": [{"price": "99.1", "size": "1"}], "asks": [{"price": "100.0", "size": "0"}]}), false)
        .expect("diff");
    assert_eq!((j.best_bid(), j.best_ask()), (Some(99.1), Some(100.1)));
    j.apply_lighter_json(&json!({"bids": [{"price": "98.9", "size": "1"}], "asks": [{"price": "100.2", "size": "3"}]}), true)
        .expect("snap");
    assert_eq!((j.best_bid(), j.best_ask()), (Some(98.9), Some(100.2)));
}

// =============================================================================================
// test_engine.py :190 / :204, test_review_group3.py :197
// =============================================================================================

#[test]
fn test_book_bbo_updates_top_and_ignores_older_frames() {
    let mut b = OrderBook::new();
    b.apply_hl(&levels(&[("100.0", "5"), ("99.9", "7")]), &levels(&[("100.1", "5"), ("100.2", "7")]), 1000).unwrap();
    b.apply_hl_bbo(Some(&lv("99.95", "3")), Some(&lv("100.15", "4")), 1100).unwrap();
    assert_eq!((b.best_bid(), b.best_ask()), (Some(99.95), Some(100.15)));
    let bids: Vec<f64> = b.sorted_bids().iter().map(|x| x.0).collect();
    let asks: Vec<f64> = b.sorted_asks().iter().map(|x| x.0).collect();
    assert!(!bids.contains(&100.0) && !asks.contains(&100.1), "crossed levels gone");
    assert_eq!(b.sorted_bids()[1], (99.9, 7.0), "deeper levels kept");
    assert_eq!(b.sorted_asks()[1], (100.2, 7.0));
    b.apply_hl(&levels(&[("100.0", "5")]), &levels(&[("100.1", "5")]), 1050).unwrap();
    assert_eq!(b.best_bid(), Some(99.95), "older snapshot ignored");
    b.apply_hl(&levels(&[("100.0", "5")]), &levels(&[("100.1", "5")]), 1200).unwrap();
    assert_eq!((b.best_bid(), b.best_ask()), (Some(100.0), Some(100.1)), "newer one wins");

    // apply_hl_bbo is a no-op before ready / with a None side
    let mut n = OrderBook::new();
    n.apply_hl_bbo(Some(&lv("1", "1")), Some(&lv("2", "1")), 5).unwrap();
    assert!(n.bids.is_empty() && !n.ready && n.ex_ts == 0);
    b.apply_hl_bbo(None, Some(&lv("100.05", "1")), 1300).unwrap();
    assert_eq!(b.best_ask(), Some(100.1));
    assert_eq!(b.ex_ts, 1200);
}

#[test]
fn test_book_top_move_bps() {
    let mut b = OrderBook::new();
    b.apply_hl(&levels(&[("100.0", "1")]), &levels(&[("100.1", "1")]), 0).unwrap();
    b.apply_hl(&levels(&[("99.9", "1")]), &levels(&[("100.1", "1")]), 0).unwrap();
    approx(b.top_move_bps(Side::Bid, 2.0), -10.0, 1e-6);
    approx(b.top_move_bps(Side::Ask, 2.0), 0.0, 1e-6);
}

#[test]
fn test_a_crossed_book_is_not_fresh() {
    let mut b = OrderBook::new();
    b.apply_hl(&levels(&[("2.01", "10")]), &levels(&[("2.00", "10")]), 0).unwrap();
    assert!(!b.is_fresh(10.0));
    b.apply_hl(&levels(&[("1.99", "10")]), &levels(&[("2.00", "10")]), 0).unwrap();
    assert!(b.is_fresh(10.0));
    // locked top is not fresh either
    b.apply_hl(&levels(&[("2.00", "10")]), &levels(&[("2.00", "10")]), 0).unwrap();
    assert!(!b.is_fresh(10.0));
}

// =============================================================================================
// golden vectors from the Python reference (TKN-shaped books)
// =============================================================================================

fn tkn_books() -> (OrderBook, OrderBook) {
    let e = make_book(&[("1.5391", "812.3"), ("1.5389", "400.0"), ("1.5385", "1500.7")], &[("1.5398", "300.1"), ("1.5401", "900.0")]);
    let h = make_book(&[("1.5352", "120.55"), ("1.5350", "800.00")], &[("1.5360", "95.12"), ("1.5362", "410.33"), ("1.5370", "2000.00")]);
    (e, h)
}

fn reprs(p: &entropy_arb_rs::book::ArbPlan) -> Vec<String> {
    [
        p.qty,
        p.buy_limit,
        p.sell_limit,
        p.buy_notional,
        p.sell_notional,
        p.q_max,
        p.q_max_notional,
        p.top_premium_bps,
        p.marginal_premium_bps,
        p.buy_fee,
        p.sell_fee,
        p.exp_edge_usd(),
        p.gross_edge_usd(),
    ]
    .iter()
    .map(|x| repr_f64(*x))
    .collect()
}

#[test]
fn golden_plan_arb_tkn_sell_entropy() {
    let (e, h) = tkn_books();
    let kw = PlanParams {
        threshold_bps: 20.0,
        buy_fee_bps: 0.0,
        sell_fee_bps: 0.1,
        take_fraction: 0.5,
        cap_notional: 300.0,
        min_base: 5.0,
        min_notional: 11.0,
        size_step: 0.1,
    };
    let (p, r) = plan_arb(&h, &e, &kw);
    assert_eq!(r, PlanReason::Ok);
    assert_eq!(
        reprs(&p.expect("plan")),
        [
            "47.5", "1.536", "1.5391", "72.96000000000001", "73.10725", "95.12", "146.10432", "20.182291666666075",
            "20.182291666666075", "0.0", "1e-05", "0.14651892749998296", "0.14724999999998545"
        ]
    );
    let gold0 = [
        "195.3", "1.5362", "1.5391", "300.00083600000005", "300.58623", "2505.45", "3850.453266", "20.182291666666075",
        "18.877750292929374", "0.0", "1e-05", "0.5823881376999793", "0.5853939999999511",
    ];
    for thr in [0.0, -1e6] {
        let (p, r) = plan_arb(&h, &e, &PlanParams { threshold_bps: thr, ..kw });
        assert_eq!(r, PlanReason::Ok);
        assert_eq!(reprs(&p.expect("plan")), gold0, "threshold {thr}");
    }
    // cap 7 USD -> floor_step(7/1.536, 0.1) = 4.5 < min_base 5
    let (p, r) = plan_arb(&h, &e, &PlanParams { cap_notional: 7.0, ..kw });
    assert!(p.is_none());
    assert_eq!(r, PlanReason::BelowMinBase);
    assert!(r.edge_present());
    // empty side
    let (p, r) = plan_arb(&OrderBook::new(), &e, &kw);
    assert!(p.is_none() && r == PlanReason::EmptyBook && !r.edge_present());
}

#[test]
fn golden_plan_arb_tkn_take_profit_buy_entropy() {
    // _plan_tp: threshold -1e6 crosses ALL overlapping depth even at a loss (H8)
    let (e, h) = tkn_books();
    let kw = PlanParams {
        threshold_bps: -1e6,
        buy_fee_bps: 0.1,
        sell_fee_bps: 0.0,
        take_fraction: 0.5,
        cap_notional: 1000.0,
        min_base: 5.0,
        min_notional: 11.0,
        size_step: 0.1,
    };
    let (p, r) = plan_arb(&e, &h, &kw);
    assert_eq!(r, PlanReason::Ok);
    let p = p.expect("plan");
    let got: Vec<String> = [
        p.qty,
        p.buy_limit,
        p.sell_limit,
        p.buy_notional,
        p.sell_notional,
        p.q_max,
        p.q_max_notional,
        p.top_premium_bps,
        p.marginal_premium_bps,
        p.exp_edge_usd(),
    ]
    .iter()
    .map(|x| repr_f64(*x))
    .collect();
    assert_eq!(
        got,
        [
            "460.2", "1.5401", "1.535", "708.66399", "706.4311099999999", "920.5500000000001", "1417.6490250000002",
            "-29.874009611638996", "-33.114732809558234", "-2.239966639900217"
        ]
    );
}

#[test]
fn golden_crossable_walk_floor() {
    let (q, n) = crossable_base(&[(1.5360, 95.12), (1.5362, 410.33)], &[(1.5391, 812.3)], 0.002, 0.0, 1e-5);
    assert_eq!((repr_f64(q), repr_f64(n)), ("95.12".to_string(), "146.10432".to_string()));
    let (m, n) = walk_depth(&[(1.5360, 95.12), (1.5362, 410.33), (1.5370, 2000.0)], 300.3);
    assert_eq!((repr_f64(m), repr_f64(n)), ("1.5362".to_string(), "461.301836".to_string()));
    assert_eq!(repr_f64(floor_step(0.3, 0.1)), "0.3");
    assert_eq!(repr_f64(floor_step(97.65999999, 0.01)), "97.65");
    assert_eq!(repr_f64(floor_step(195.3 / 2.0, 0.1)), "97.6");
    // walk beyond the book: last level price, whole-book notional
    let (m, n) = walk_depth(&[(1.0, 1.0), (2.0, 1.0)], 5.0);
    assert_eq!((m, n), (2.0, 3.0));
}

#[test]
fn arbplan_replace_keeps_premiums() {
    // engine.py:1098 dataclasses.replace(plan, qty=..., buy_notional=allowed*buy_limit, ...)
    let (e, h) = tkn_books();
    let (p, _) = plan_arb(&h, &e, &PlanParams { threshold_bps: 20.0, buy_fee_bps: 0.0, sell_fee_bps: 0.1, take_fraction: 0.5, cap_notional: 300.0, min_base: 5.0, min_notional: 11.0, size_step: 0.1 });
    let p = p.expect("plan");
    let allowed = 10.0;
    let q = entropy_arb_rs::book::ArbPlan { qty: allowed, buy_notional: allowed * p.buy_limit, sell_notional: allowed * p.sell_limit, ..p.clone() };
    assert_eq!(q.top_premium_bps, p.top_premium_bps);
    assert_eq!(q.q_max, p.q_max);
    assert_eq!(q.gross_edge_usd(), allowed * p.sell_limit - allowed * p.buy_limit);
}

// =============================================================================================
// OrderBook quirks
// =============================================================================================

#[tokio::test(start_paused = true)]
async fn mark_update_clear_and_history_quirks() {
    let clk = install_clock(1_000.0);
    let mut b = OrderBook::new();
    assert_eq!(b.top_quiet_sec(), 1_000.0, "never changed -> now - 0");
    // empty snapshot still sets ready, but is not fresh
    b.apply_hl(&[], &[], 0).unwrap();
    assert!(b.ready && !b.is_fresh(10.0));
    assert_eq!(b.top, (None, None));
    assert_eq!(b.top_change_ts, 0.0, "(None, None) == initial _top: no change");
    clk.set_wall(1_001.0);
    b.apply_hl(&levels(&[("1.5", "1")]), &[], 0).unwrap();
    assert_eq!(b.top, (Some(1.5), None));
    assert_eq!(b.top_change_ts, 1_001.0);
    assert!(b.top_hist.is_empty(), "one-sided top: no history entry");
    clk.set_wall(1_002.0);
    b.apply_hl(&levels(&[("1.5", "1")]), &levels(&[("1.6", "1")]), 0).unwrap();
    assert_eq!(b.top_hist.len(), 1);
    // identical snapshot: last_update_ts advances, top_change_ts does not (CB-1)
    clk.set_wall(1_003.0);
    b.apply_hl(&levels(&[("1.5", "2")]), &levels(&[("1.6", "1")]), 0).unwrap();
    assert_eq!((b.last_update_ts, b.alive_ts, b.top_change_ts), (1_003.0, 1_003.0, 1_002.0));
    assert_eq!(b.top_quiet_sec(), 1.0);
    // touch only moves alive_ts
    clk.set_wall(1_004.0);
    b.touch();
    assert_eq!((b.alive_ts, b.last_update_ts), (1_004.0, 1_003.0));
    // is_fresh: inclusive age
    clk.set_wall(1_014.0);
    assert!(b.is_fresh(10.0));
    clk.set_wall(1_014.5);
    assert!(!b.is_fresh(10.0));
    // clear(): sides, ready, ex_ts only
    b.ex_ts = 77;
    b.clear();
    assert!(b.bids.is_empty() && b.asks.is_empty() && !b.ready && b.ex_ts == 0);
    assert_eq!(b.top, (Some(1.5), Some(1.6)));
    assert_eq!((b.top_change_ts, b.last_update_ts, b.alive_ts), (1_002.0, 1_003.0, 1_004.0));
    assert_eq!(b.top_hist.len(), 1);
    // same top after reconnect: top_change_ts NOT bumped (book-quote §1.3)
    clk.set_wall(1_020.0);
    b.apply_hl(&levels(&[("1.5", "1")]), &levels(&[("1.6", "1")]), 0).unwrap();
    assert_eq!(b.top_change_ts, 1_002.0);
    assert_eq!(b.top_hist.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn top_move_bps_reference_is_top_standing_at_cutoff() {
    let clk = install_clock(1_000.0);
    let mut b = OrderBook::new();
    b.apply_hl(&levels(&[("100.0", "1")]), &levels(&[("100.2", "1")]), 0).unwrap(); // t=1000
    clk.set_wall(1_001.0);
    b.apply_hl(&levels(&[("100.1", "1")]), &levels(&[("100.2", "1")]), 0).unwrap(); // t=1001
    clk.set_wall(1_003.5);
    b.apply_hl(&levels(&[("100.3", "1")]), &levels(&[("100.4", "1")]), 0).unwrap(); // t=1003.5
    // cutoff 1001.5 -> ref = (1001, 100.1, 100.2)
    approx(b.top_move_bps(Side::Bid, 2.0), (100.3 / 100.1 - 1.0) * 1e4, 1e-12);
    approx(b.top_move_bps(Side::Ask, 2.0), (100.4 / 100.2 - 1.0) * 1e4, 1e-12);
    // window longer than history -> oldest entry (H5)
    approx(b.top_move_bps(Side::Bid, 60.0), (100.3 / 100.0 - 1.0) * 1e4, 1e-12);
    // uses the cached _top, even after clear()
    b.clear();
    approx(b.top_move_bps(Side::Bid, 2.0), (100.3 / 100.1 - 1.0) * 1e4, 1e-12);
}

#[test]
fn top_hist_maxlen_200() {
    let mut b = OrderBook::new();
    for i in 0..250 {
        let bid = format!("{}", 100 + (i % 2));
        b.apply_hl(&levels(&[(&bid, "1")]), &levels(&[("200", "1")]), 0).unwrap();
    }
    assert_eq!(b.top_hist.len(), TOP_HIST_MAX);
}

#[test]
fn bbo_overlay_quirks() {
    let mut b = OrderBook::new();
    b.apply_hl(&levels(&[("10.0", "1"), ("9.9", "2"), ("9.8", "3")]), &levels(&[("10.1", "1"), ("10.2", "2")]), 100).unwrap();
    // size 0 on the bid side: drops better levels, does NOT delete an existing level at bpx, no insert
    b.apply_hl_bbo(Some(&lv("9.9", "0")), Some(&lv("10.1", "5")), 110).unwrap();
    assert_eq!(b.sorted_bids(), vec![(9.9, 2.0), (9.8, 3.0)]);
    assert_eq!(b.sorted_asks(), vec![(10.1, 5.0), (10.2, 2.0)]);
    // worse new top: deeper stale levels stay (H4), new level inserted
    b.apply_hl_bbo(Some(&lv("9.95", "4")), Some(&lv("10.15", "1")), 120).unwrap();
    assert_eq!(b.sorted_bids(), vec![(9.95, 4.0), (9.9, 2.0), (9.8, 3.0)]);
    assert_eq!(b.sorted_asks(), vec![(10.15, 1.0), (10.2, 2.0)]);
    // stale bbo: touch only
    let lu = b.last_update_ts;
    b.apply_hl_bbo(Some(&lv("1", "1")), Some(&lv("99", "1")), 119).unwrap();
    assert_eq!(b.best_bid(), Some(9.95));
    assert_eq!(b.last_update_ts, lu);
    assert_eq!(b.ex_ts, 120);
    // ex_ts 0 always accepted, does not move _ex_ts
    b.apply_hl(&levels(&[("5", "1")]), &levels(&[("6", "1")]), 0).unwrap();
    assert_eq!((b.best_bid(), b.ex_ts), (Some(5.0), 120));
    // equal ex_ts accepted
    b.apply_hl(&levels(&[("5.5", "1")]), &levels(&[("6", "1")]), 120).unwrap();
    assert_eq!(b.best_bid(), Some(5.5));
    // zero/negative sizes filtered out of an l2Book snapshot; duplicate price: later wins
    b.apply_hl(&levels(&[("5", "0"), ("4", "1"), ("4", "3")]), &levels(&[("6", "-1")]), 130).unwrap();
    assert_eq!(b.sorted_bids(), vec![(4.0, 3.0)]);
    assert!(b.asks.is_empty());
}

#[test]
fn partial_apply_on_bad_level() {
    // HL: `self.bids = {...}` is assigned before the asks comprehension raises; _ex_ts already moved
    let mut b = make_book(&[("1", "1")], &[("2", "1")]);
    let lu = b.last_update_ts;
    let err = b.apply_hl(&levels(&[("1.1", "1")]), &levels(&[("x", "1")]), 500);
    assert!(err.is_err());
    assert_eq!(b.sorted_bids(), vec![(1.1, 1.0)]);
    assert_eq!(b.sorted_asks(), vec![(2.0, 1.0)]);
    assert_eq!(b.ex_ts, 500);
    assert_eq!(b.last_update_ts, lu, "no _mark_update");
    // JSON: missing "px" with sz <= 0 does not raise (the condition is evaluated first)
    let mut j = OrderBook::new();
    j.apply_hl_json(&json!([[{"sz": "0"}, {"px": "1.5", "sz": "2"}], [{"px": "1.6", "sz": "1"}]]), 0).unwrap();
    assert_eq!(j.sorted_bids(), vec![(1.5, 2.0)]);
    assert!(j.apply_hl_json(&json!([[{"px": "1.5"}], []]), 0).is_err(), "KeyError 'sz'");
    assert!(j.apply_hl_json(&json!([[]]), 0).is_err(), "IndexError levels[1]");
    // stale frame: levels never looked at
    j.ex_ts = 10;
    assert!(j.apply_hl_json(&json!("garbage"), 5).is_ok());
    // Lighter: parse+mutate interleaved per level
    let mut l = make_book(&[("1", "1")], &[("2", "1")]);
    let e = l.apply_lighter_json(&json!({"bids": [{"price": "1.1", "size": "4"}, {"price": "bad", "size": "1"}]}), false);
    assert!(e.is_err());
    assert_eq!(l.sorted_bids(), vec![(1.1, 4.0), (1.0, 1.0)]);
    // `ob.get(name) or []`: null / missing sides are empty
    l.apply_lighter_json(&json!({"bids": null}), false).unwrap();
    // size as a JSON number is accepted by float()
    l.apply_lighter_json(&json!({"asks": [{"price": 2.5, "size": 3}]}), false).unwrap();
    assert_eq!(l.sorted_asks(), vec![(2.0, 1.0), (2.5, 3.0)]);
    // a snapshot does not touch ready/_ex_ts (not a full clear)
    l.ex_ts = 9;
    l.apply_lighter_json(&json!({"bids": [], "asks": []}), true).unwrap();
    assert!(l.ready && l.ex_ts == 9 && l.bids.is_empty());
}

#[test]
fn top4_and_mid() {
    let b = make_book(&[("1.5391", "812.3"), ("1.5389", "400")], &[("1.5398", "300.1")]);
    assert_eq!(b.top4(), (Some(1.5391), Some(812.3), Some(1.5398), Some(300.1)));
    assert_eq!(b.mid(), Some((1.5391 + 1.5398) / 2.0));
    assert_eq!(OrderBook::new().mid(), None);
}

// =============================================================================================
// feeds: _chan_id, backoff
// =============================================================================================

#[test]
fn chan_id_cases() {
    assert_eq!(chan_id("order_book:32"), Some(32));
    assert_eq!(chan_id("order_book/32"), Some(32));
    assert_eq!(chan_id(""), None);
    assert_eq!(chan_id("order_book"), None);
    assert_eq!(chan_id("a/b:x/3"), None, "':' present but unparsable: no fall-through to '/'");
    assert_eq!(chan_id("order_book:4097"), Some(4097));
    assert_eq!(chan_id("x: 7 "), Some(7));
    assert_eq!(chan_id("x:1_0"), Some(10));
    assert_eq!(chan_id("x:-3"), Some(-3));
    assert_eq!(chan_id("a:1:2"), Some(2), "rsplit");
}

#[test]
fn backoff_sequence() {
    let mut b = Backoff::default();
    let seq: Vec<f64> = (0..8).map(|_| b.next_sleep()).collect();
    assert_eq!(seq, vec![1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0, 30.0]);
    b.reset();
    assert_eq!(b.next_sleep(), 1.0);
}

// =============================================================================================
// fake websocket transport
// =============================================================================================

#[derive(Debug, Clone)]
enum Step {
    Frame(String),
    /// wait this many (paused-tokio) seconds before the next step; cancel-safe
    Wait(f64),
    /// clean server close (ConnectionClosedOK)
    Closed,
    /// abnormal close / protocol error
    Fail(String),
    /// set the feed's stop event, then end cleanly
    StopThenClose,
}

struct FakeConn {
    steps: VecDeque<Step>,
    sent: Rc<RefCell<Vec<String>>>,
    closes: Rc<Cell<u32>>,
    wait_until: Option<tokio::time::Instant>,
    stop: Rc<Event>,
    done: bool,
}

#[async_trait(?Send)]
impl WsTransport for FakeConn {
    async fn send(&mut self, text: String) -> Result<(), FeedError> {
        if self.done {
            return Err(FeedError("sent 1000 (OK); then received 1000 (OK)".to_string()));
        }
        self.sent.borrow_mut().push(text);
        Ok(())
    }
    async fn recv(&mut self) -> Result<WsRecv, FeedError> {
        loop {
            let step = match self.steps.front() {
                None => {
                    self.done = true;
                    return Ok(WsRecv::ClosedOk);
                }
                Some(s) => s.clone(),
            };
            match step {
                Step::Wait(secs) => {
                    let until = *self.wait_until.get_or_insert_with(|| tokio::time::Instant::now() + std::time::Duration::from_secs_f64(secs));
                    tokio::time::sleep_until(until).await;
                    self.wait_until = None;
                    self.steps.pop_front();
                }
                Step::Frame(t) => {
                    self.steps.pop_front();
                    return Ok(WsRecv::Text(t));
                }
                Step::Closed => {
                    self.steps.pop_front();
                    self.done = true;
                    return Ok(WsRecv::ClosedOk);
                }
                Step::Fail(e) => {
                    self.steps.pop_front();
                    self.done = true;
                    return Err(FeedError(e));
                }
                Step::StopThenClose => {
                    self.steps.pop_front();
                    self.done = true;
                    self.stop.set();
                    return Ok(WsRecv::ClosedOk);
                }
            }
        }
    }
    async fn close(&mut self) {
        self.closes.set(self.closes.get() + 1);
        self.done = true;
    }
}

/// One scripted connection attempt: `Err(text)` = connect failure.
type Script = Result<Vec<Step>, String>;

struct FakeConnector {
    scripts: RefCell<VecDeque<Script>>,
    /// messages sent per successful connection, in order
    sent: RefCell<Vec<Rc<RefCell<Vec<String>>>>>,
    closes: Rc<Cell<u32>>,
    urls: RefCell<Vec<String>>,
    stop: Rc<Event>,
}

impl FakeConnector {
    fn new(scripts: Vec<Script>, stop: Rc<Event>) -> Rc<Self> {
        Rc::new(FakeConnector {
            scripts: RefCell::new(scripts.into()),
            sent: RefCell::new(Vec::new()),
            closes: Rc::new(Cell::new(0)),
            urls: RefCell::new(Vec::new()),
            stop,
        })
    }
    fn sent(&self, i: usize) -> Vec<String> {
        self.sent.borrow()[i].borrow().clone()
    }
}

#[async_trait(?Send)]
impl WsConnector for FakeConnector {
    async fn connect(&self, url: &str) -> Result<Box<dyn WsTransport>, FeedError> {
        self.urls.borrow_mut().push(url.to_string());
        let script = self.scripts.borrow_mut().pop_front();
        match script {
            None => {
                self.stop.set();
                Err(FeedError("script exhausted".to_string()))
            }
            Some(Err(e)) => Err(FeedError(e)),
            Some(Ok(steps)) => {
                let sent = Rc::new(RefCell::new(Vec::new()));
                self.sent.borrow_mut().push(sent.clone());
                Ok(Box::new(FakeConn { steps: steps.into(), sent, closes: self.closes.clone(), wait_until: None, stop: self.stop.clone(), done: false }))
            }
        }
    }
}

fn recorder() -> (NotifyFn, Rc<RefCell<Vec<FrameStamp>>>) {
    let log = Rc::new(RefCell::new(Vec::new()));
    let l2 = log.clone();
    (Rc::new(move |s: FrameStamp| l2.borrow_mut().push(s)), log)
}

fn frame(v: serde_json::Value) -> Step {
    Step::Frame(v.to_string())
}

// =============================================================================================
// HL feed
// =============================================================================================

fn hl_feed(conn: SharedConnector, notify: NotifyFn) -> HlBookFeed {
    HlBookFeed::new(VenueId::Entropy, "ENTROPY", "wss://api.hyperliquid.xyz/ws", "io:TKN", OrderBook::shared(), notify, true, conn)
}

fn l2(time: i64, bids: &[(&str, &str)], asks: &[(&str, &str)]) -> serde_json::Value {
    let side = |v: &[(&str, &str)]| v.iter().map(|(p, s)| json!({"px": p, "sz": s, "n": 1})).collect::<Vec<_>>();
    json!({"channel": "l2Book", "data": {"coin": "io:TKN", "time": time, "levels": [side(bids), side(asks)]}})
}

fn bbo(time: i64, bid: Option<(&str, &str)>, ask: Option<(&str, &str)>) -> serde_json::Value {
    let one = |x: Option<(&str, &str)>| x.map_or(serde_json::Value::Null, |(p, s)| json!({"px": p, "sz": s, "n": 2}));
    json!({"channel": "bbo", "data": {"coin": "io:TKN", "time": time, "bbo": [one(bid), one(ask)]}})
}

#[test]
fn hl_on_frame_dispatch() {
    logfmt::capture_start();
    let stop = Event::new();
    let (notify, stamps) = recorder();
    let mut f = hl_feed(FakeConnector::new(vec![], stop), notify);
    // bbo before the first l2Book: ignored (not ready) but still notifies
    f.on_frame(&bbo(900, Some(("1.5", "1")), Some(("1.6", "1")))).unwrap();
    assert_eq!(stamps.borrow().len(), 1);
    assert!(f.book.borrow().bids.is_empty());
    assert!(f.book.borrow().alive_ts > 0.0, "touched");
    // pong / subscriptionResponse: touch only, no notify
    f.on_frame(&json!({"channel": "pong"})).unwrap();
    f.on_frame(&json!({"channel": "subscriptionResponse", "data": {"method": "subscribe"}})).unwrap();
    assert_eq!(stamps.borrow().len(), 1);
    // other coin: ignored, no notify
    f.on_frame(&json!({"channel": "l2Book", "data": {"coin": "io:ABC", "time": 1, "levels": [[], []]}})).unwrap();
    assert_eq!(stamps.borrow().len(), 1);
    // first l2Book: snapshot log once, notify with exchange stamp
    f.on_frame(&l2(1000, &[("1.5391", "812.3"), ("1.5389", "400.0")], &[("1.5398", "300.1")])).unwrap();
    f.on_frame(&l2(1001, &[("1.5391", "812.3")], &[("1.5398", "300.1")])).unwrap();
    {
        let s = stamps.borrow();
        assert_eq!(s.len(), 3);
        assert_eq!((s[1].venue, s[1].ex_ts_ms), (VenueId::Entropy, Some(1000)));
    }
    // stale l2Book (older than an applied bbo): dropped, but notify still fires
    f.on_frame(&bbo(1100, Some(("1.5392", "5.0")), Some(("1.5397", "6.0")))).unwrap();
    f.on_frame(&l2(1050, &[("9", "1")], &[("10", "1")])).unwrap();
    assert_eq!(f.book.borrow().best_bid(), Some(1.5392));
    assert_eq!(stamps.borrow().len(), 5);
    // null bbo side: ignored, notifies
    f.on_frame(&bbo(1200, None, Some(("1.5396", "1")))).unwrap();
    assert_eq!(f.book.borrow().best_ask(), Some(1.5397));
    assert_eq!(stamps.borrow().len(), 6);
    // "bbo": null -> [None, None] -> ignored, notifies; missing time -> ex 0 -> stamp None
    f.on_frame(&json!({"channel": "bbo", "data": {"coin": "io:TKN", "bbo": null}})).unwrap();
    assert_eq!(stamps.borrow().last().map(|s| s.ex_ts_ms), Some(None));
    // bad shapes raise
    assert!(f.on_frame(&json!([1, 2])).is_err(), "msg.get on a list");
    assert!(f.on_frame(&json!({"channel": "l2Book", "data": {"coin": "io:TKN"}})).is_err(), "KeyError levels");
    assert!(f.on_frame(&json!({"channel": "l2Book", "data": {"coin": "io:TKN", "time": "abc", "levels": [[], []]}})).is_err());
    assert!(f.on_frame(&json!({"channel": "bbo", "data": {"coin": "io:TKN", "time": 1300, "bbo": 5}})).is_err(), "len(int)");
    assert!(f.on_frame(&json!({"channel": "l2Book", "data": [1]})).is_err(), "data not a dict");
    // "time" as a numeric string / float is accepted like int()
    f.on_frame(&json!({"channel": "l2Book", "data": {"coin": "io:TKN", "time": "1400", "levels": [[{"px": "1.5", "sz": "1"}], [{"px": "1.6", "sz": "1"}]]}})).unwrap();
    assert_eq!(f.book.borrow().ex_ts, 1400);
    f.on_frame(&json!({"channel": "l2Book", "data": {"coin": "io:TKN", "time": 1500.9, "levels": [[], []]}})).unwrap();
    assert_eq!(f.book.borrow().ex_ts, 1500);
    let msgs = logfmt::capture_take_msgs();
    assert_eq!(msgs, vec!["[ENTROPY] snapshot: 2 bids / 1 asks".to_string()]);
}

#[tokio::test(start_paused = true)]
async fn hl_run_replay_recorded_frames() {
    logfmt::capture_start();
    let stop = Event::new();
    let conn = FakeConnector::new(
        vec![
            Ok(vec![
                frame(json!({"channel": "subscriptionResponse", "data": {"method": "subscribe", "subscription": {"type": "l2Book", "coin": "io:TKN", "fast": true}}})),
                frame(json!({"channel": "subscriptionResponse", "data": {"method": "subscribe", "subscription": {"type": "bbo", "coin": "io:TKN"}}})),
                frame(l2(1_762_250_000_100, &[("1.5391", "812.3"), ("1.5389", "400.0"), ("1.5385", "1500.7")], &[("1.5398", "300.1"), ("1.5401", "900.0")])),
                frame(bbo(1_762_250_000_180, Some(("1.5393", "50.0")), Some(("1.5398", "120.4")))),
                frame(l2(1_762_250_000_150, &[("1.5000", "1.0")], &[("1.6000", "1.0")])), // older than the bbo -> dropped
                Step::Wait(6.0),
                frame(json!({"channel": "pong"})),
                frame(l2(1_762_250_000_600, &[("1.5394", "10.0"), ("1.5390", "20.0")], &[("1.5399", "30.0")])),
                Step::Closed,
            ]),
            Err("[Errno 111] Connect call failed".to_string()),
            Ok(vec![Step::Frame("{not json".to_string())]),
            Ok(vec![frame(l2(5, &[("1.5", "1")], &[("1.6", "1")])), Step::StopThenClose]),
        ],
        stop.clone(),
    );
    let (notify, stamps) = recorder();
    let feed = hl_feed(conn.clone(), notify);
    let book = feed.book.clone();
    let t0 = tokio::time::Instant::now();
    feed.run(stop.clone()).await;

    // exact subscribe frames + one app ping 5 s after connect (json.dumps spacing)
    assert_eq!(
        conn.sent(0),
        vec![
            r#"{"method": "subscribe", "subscription": {"type": "l2Book", "coin": "io:TKN", "fast": true}}"#.to_string(),
            r#"{"method": "subscribe", "subscription": {"type": "bbo", "coin": "io:TKN"}}"#.to_string(),
            r#"{"method": "ping"}"#.to_string(),
        ]
    );
    assert_eq!(conn.urls.borrow().len(), 4);
    assert!(conn.urls.borrow().iter().all(|u| u == "wss://api.hyperliquid.xyz/ws"));
    // timeline: 6 s wait, clean close -> sleep 1, connect error -> sleep 2, bad json (frame reset backoff) -> sleep 1
    assert_eq!(tokio::time::Instant::now() - t0, std::time::Duration::from_secs(10));

    let msgs = logfmt::capture_take_msgs();
    assert_eq!(
        msgs,
        vec![
            "[ENTROPY] connected (official ws, io:TKN)",
            "[ENTROPY] snapshot: 3 bids / 2 asks",
            "[ENTROPY] ws error: [Errno 111] Connect call failed — reconnect in 2s",
            "[ENTROPY] connected (official ws, io:TKN)",
            // the json error text is serde's (accepted deviation, DESIGN §13); prefix + backoff checked below
            msgs[4].as_str(),
            "[ENTROPY] connected (official ws, io:TKN)",
            "[ENTROPY] snapshot: 1 bids / 1 asks",
        ]
    );
    assert!(msgs[4].starts_with("[ENTROPY] ws error: ") && msgs[4].ends_with(" — reconnect in 1s"), "{}", msgs[4]);

    // after the run: ready False, last notify is the disconnect stamp
    assert!(!book.borrow().ready);
    let s = stamps.borrow();
    // conn1: l2 + bbo + stale l2 + l2 = 4 notifies, + disconnect; conn2 fail: disconnect; conn3: disconnect;
    // conn4: l2 + disconnect
    assert_eq!(s.len(), 4 + 1 + 1 + 1 + 2);
    assert_eq!(s[0].ex_ts_ms, Some(1_762_250_000_100));
    assert_eq!(s[2].ex_ts_ms, Some(1_762_250_000_150), "stale frame still notifies");
    assert_eq!(s[4].ex_ts_ms, None, "disconnect stamp");
    assert_eq!(conn.closes.get(), 3, "__aexit__ close on every opened connection");
}

#[tokio::test(start_paused = true)]
async fn hl_run_book_state_during_replay() {
    // Same frames as the replay, checked frame by frame through on_frame.
    let stop = Event::new();
    let (notify, _stamps) = recorder();
    let mut f = hl_feed(FakeConnector::new(vec![], stop), notify);
    f.on_frame(&l2(100, &[("1.5391", "812.3"), ("1.5389", "400.0"), ("1.5385", "1500.7")], &[("1.5398", "300.1"), ("1.5401", "900.0")])).unwrap();
    f.on_frame(&bbo(180, Some(("1.5393", "50.0")), Some(("1.5398", "120.4")))).unwrap();
    {
        let b = f.book.borrow();
        assert_eq!(b.sorted_bids(), vec![(1.5393, 50.0), (1.5391, 812.3), (1.5389, 400.0), (1.5385, 1500.7)]);
        assert_eq!(b.sorted_asks(), vec![(1.5398, 120.4), (1.5401, 900.0)]);
        assert_eq!(b.ex_ts, 180);
    }
    f.on_frame(&l2(150, &[("1.5000", "1.0")], &[("1.6000", "1.0")])).unwrap();
    assert_eq!(f.book.borrow().best_bid(), Some(1.5393));
    f.on_frame(&l2(600, &[("1.5394", "10.0"), ("1.5390", "20.0")], &[("1.5399", "30.0")])).unwrap();
    let b = f.book.borrow();
    assert_eq!(b.sorted_bids(), vec![(1.5394, 10.0), (1.5390, 20.0)]);
    assert_eq!(b.sorted_asks(), vec![(1.5399, 30.0)]);
    assert!(b.is_fresh(10.0));
}

#[tokio::test(start_paused = true)]
async fn hl_run_no_bbo_subscription_and_ping_cadence() {
    let stop = Event::new();
    let conn = FakeConnector::new(vec![Ok(vec![Step::Wait(16.0), Step::StopThenClose])], stop.clone());
    let (notify, stamps) = recorder();
    let mut feed = hl_feed(conn.clone(), notify);
    feed.use_bbo = false;
    feed.run(stop).await;
    let sent = conn.sent(0);
    assert_eq!(sent.len(), 1 + 3, "l2Book subscribe + pings at 5, 10, 15 s");
    assert!(sent[1..].iter().all(|m| m == r#"{"method": "ping"}"#));
    assert_eq!(stamps.borrow().len(), 1, "only the disconnect notify");
}

// =============================================================================================
// Lighter feed
// =============================================================================================

const LURL: &str = "wss://mainnet.zklighter.elliot.ai/stream";

fn lighter_feed(conn: SharedConnector, notify: NotifyFn) -> LighterBookFeed {
    LighterBookFeed::new(VenueId::Hedge, "LIGHTER", LURL, 4097, OrderBook::shared(), notify, conn)
}

fn lsnap(market: i64, nonce: serde_json::Value, bids: &[(&str, &str)], asks: &[(&str, &str)]) -> serde_json::Value {
    let side = |v: &[(&str, &str)]| v.iter().map(|(p, s)| json!({"price": p, "size": s})).collect::<Vec<_>>();
    json!({"type": "subscribed/order_book", "channel": format!("order_book:{market}"),
           "order_book": {"code": 0, "nonce": nonce, "asks": side(asks), "bids": side(bids), "offset": 41}})
}

fn ldiff(market: i64, begin: serde_json::Value, nonce: serde_json::Value, bids: &[(&str, &str)], asks: &[(&str, &str)]) -> serde_json::Value {
    let side = |v: &[(&str, &str)]| v.iter().map(|(p, s)| json!({"price": p, "size": s})).collect::<Vec<_>>();
    json!({"type": "update/order_book", "channel": format!("order_book:{market}"),
           "order_book": {"code": 0, "begin_nonce": begin, "nonce": nonce, "asks": side(asks), "bids": side(bids), "offset": 42}})
}

#[tokio::test(start_paused = true)]
async fn lighter_run_replay_snapshot_diffs_gap() {
    logfmt::capture_start();
    let stop = Event::new();
    let conn = FakeConnector::new(
        vec![Ok(vec![
            frame(json!({"type": "connected", "session_id": "abc"})),
            // a diff before any snapshot is dropped
            frame(ldiff(4097, json!(1), json!(2), &[("1.5000", "1.00")], &[])),
            frame(lsnap(4097, json!(10), &[("1.5352", "120.55"), ("1.5350", "800.00")], &[("1.5360", "95.12"), ("1.5362", "410.33")])),
            frame(ldiff(4097, json!(11), json!(12), &[("1.5352", "0.00"), ("1.5353", "5.00")], &[("1.5360", "90.00")])),
            frame(ldiff(1, json!(99), json!(100), &[("9.0", "1")], &[])), // other market
            frame(json!({"type": "ping"})),
            frame(ldiff(4097, json!(12), json!(13), &[], &[("1.5361", "7.00")])), // begin <= prev+1: applied
            frame(json!({"type": "error", "message": "x"})), // ignored type
            frame(ldiff(4097, json!(20), json!(21), &[("1.6", "1")], &[])),   // gap
            frame(ldiff(4097, json!(22), json!(23), &[("1.7", "1")], &[])),   // dropped until a snapshot
            frame(lsnap(4097, json!(30), &[("1.5340", "1.00")], &[("1.5370", "2.00")])),
            frame(ldiff(4097, json!(31), serde_json::Value::Null, &[("1.5341", "3.00")], &[])), // nonce missing: kept
            frame(ldiff(4097, json!(31), json!(32), &[], &[])),
            Step::StopThenClose,
        ])],
        stop.clone(),
    );
    let (notify, stamps) = recorder();
    let feed = lighter_feed(conn.clone(), notify);
    let book = feed.book.clone();
    feed.run(stop).await;

    assert_eq!(
        conn.sent(0),
        vec![
            r#"{"type": "subscribe", "channel": "order_book/4097"}"#.to_string(),
            r#"{"type": "pong"}"#.to_string(),
            r#"{"type": "unsubscribe", "channel": "order_book/4097"}"#.to_string(),
            r#"{"type": "subscribe", "channel": "order_book/4097"}"#.to_string(),
        ]
    );
    assert_eq!(
        logfmt::capture_take_msgs(),
        vec![
            format!("[LIGHTER] connected ({LURL})"),
            "[LIGHTER] snapshot: 2 bids / 2 asks".to_string(),
            "[LIGHTER] diff gap (had 13, got 20) — resubscribing".to_string(),
            "[LIGHTER] snapshot: 1 bids / 1 asks".to_string(),
        ]
    );
    let b = book.borrow();
    assert!(!b.ready, "ready=False after the connection ended");
    assert_eq!(b.sorted_bids(), vec![(1.5341, 3.0), (1.534, 1.0)]);
    assert_eq!(b.sorted_asks(), vec![(1.537, 2.0)]);
    let s = stamps.borrow();
    // snapshot, diff, diff, gap-clear, snapshot, diff, diff, disconnect
    assert_eq!(s.len(), 8);
    assert!(s.iter().all(|x| x.venue == VenueId::Hedge && x.ex_ts_ms.is_none()));
}

#[tokio::test(start_paused = true)]
async fn lighter_book_state_after_diffs() {
    let stop = Event::new();
    let (notify, _s) = recorder();
    let conn = FakeConnector::new(vec![Ok(vec![])], stop.clone());
    let mut f = lighter_feed(conn.clone(), notify);
    let mut ws = conn.connect(LURL).await.expect("fake");
    f.handle_book(ws.as_mut(), &lsnap(4097, json!(10), &[("1.5352", "120.55")], &[("1.5360", "95.12")]), true).await.unwrap();
    assert_eq!(f.nonce, Some(NonceVal::Int(10)));
    assert!(f.synced);
    f.handle_book(ws.as_mut(), &ldiff(4097, json!(11), json!(12), &[("1.5352", "0.00"), ("1.5353", "5.00")], &[("1.5360", "90.00")]), false)
        .await
        .unwrap();
    assert_eq!(f.nonce.as_ref().and_then(|n| n.as_i64()), Some(12));
    assert_eq!(f.book.borrow().sorted_bids(), vec![(1.5353, 5.0)]);
    assert_eq!(f.book.borrow().sorted_asks(), vec![(1.536, 90.0)]);
    // channel with '/' separator is accepted; missing channel ignored; non-str channel raises
    f.handle_book(ws.as_mut(), &json!({"channel": "order_book/4097", "order_book": {"begin_nonce": 13, "nonce": 14, "asks": [{"price": "1.5361", "size": "1"}]}}), false)
        .await
        .unwrap();
    assert_eq!(f.book.borrow().sorted_asks().len(), 2);
    f.handle_book(ws.as_mut(), &json!({"order_book": {}}), false).await.unwrap();
    assert!(f.handle_book(ws.as_mut(), &json!({"channel": 5, "order_book": {}}), false).await.is_err());
    // our market without "order_book" -> KeyError even when not a snapshot
    assert!(f.handle_book(ws.as_mut(), &json!({"channel": "order_book:4097"}), false).await.is_err());
}

#[tokio::test(start_paused = true)]
async fn lighter_feed_forwards_exchange_timestamp_in_frame_stamp() {
    let stop = Event::new();
    let (notify, stamps) = recorder();
    let conn = FakeConnector::new(vec![Ok(vec![])], stop.clone());
    let mut f = lighter_feed(conn.clone(), notify);
    let mut ws = conn.connect(LURL).await.expect("fake");

    let mut snap = lsnap(4097, json!(10), &[("1.5352", "120.55")], &[("1.5360", "95.12")]);
    snap.as_object_mut().unwrap().insert("timestamp".into(), json!(1_796_183_760_123_i64));
    f.handle_book(ws.as_mut(), &snap, true).await.unwrap();

    let mut diff = ldiff(4097, json!(11), json!(11), &[("1.5353", "5.00")], &[]);
    diff.as_object_mut().unwrap().insert("timestamp".into(), json!(1_796_183_760_456_i64));
    f.handle_book(ws.as_mut(), &diff, false).await.unwrap();

    let s = stamps.borrow();
    assert_eq!(s.len(), 2);
    assert_eq!(s[0].ex_ts_ms, Some(1_796_183_760_123));
    assert_eq!(s[1].ex_ts_ms, Some(1_796_183_760_456));
}

#[tokio::test(start_paused = true)]
async fn lighter_string_nonce_raises_on_next_diff_and_reconnects() {
    logfmt::capture_start();
    let stop = Event::new();
    let conn = FakeConnector::new(
        vec![
            Ok(vec![
                frame(lsnap(4097, json!("10"), &[("1.5", "1")], &[("1.6", "1")])),
                frame(ldiff(4097, json!(11), json!(12), &[], &[])),
            ]),
            Ok(vec![Step::Fail("received 1011 (internal error); then sent 1011 (internal error)".to_string())]),
            Ok(vec![Step::StopThenClose]),
        ],
        stop.clone(),
    );
    let (notify, _s) = recorder();
    let t0 = tokio::time::Instant::now();
    lighter_feed(conn.clone(), notify).run(stop).await;
    let msgs = logfmt::capture_take_msgs();
    assert_eq!(msgs[0], format!("[LIGHTER] connected ({LURL})"));
    assert_eq!(msgs[1], "[LIGHTER] snapshot: 1 bids / 1 asks");
    assert!(msgs[2].starts_with("[LIGHTER] ws error: ") && msgs[2].ends_with(" — reconnect in 1s"), "{}", msgs[2]);
    assert_eq!(msgs[3], format!("[LIGHTER] connected ({LURL})"));
    // no frame on conn 2 -> backoff not reset: 2s
    assert_eq!(msgs[4], "[LIGHTER] ws error: received 1011 (internal error); then sent 1011 (internal error) — reconnect in 2s");
    assert_eq!(msgs[5], format!("[LIGHTER] connected ({LURL})"));
    assert_eq!(msgs.len(), 6);
    assert_eq!(tokio::time::Instant::now() - t0, std::time::Duration::from_secs(3));
}

#[tokio::test(start_paused = true)]
async fn lighter_clean_close_sleeps_backoff_silently() {
    logfmt::capture_start();
    let stop = Event::new();
    // no frames at all: backoff keeps doubling across clean closes (H10)
    let conn = FakeConnector::new(vec![Ok(vec![Step::Closed]), Ok(vec![Step::Closed]), Ok(vec![Step::Closed]), Ok(vec![Step::StopThenClose])], stop.clone());
    let (notify, stamps) = recorder();
    let t0 = tokio::time::Instant::now();
    lighter_feed(conn, notify).run(stop).await;
    assert_eq!(tokio::time::Instant::now() - t0, std::time::Duration::from_secs(1 + 2 + 4));
    let msgs = logfmt::capture_take_msgs();
    assert_eq!(msgs.len(), 4);
    assert!(msgs.iter().all(|m| m.starts_with("[LIGHTER] connected (")));
    assert_eq!(stamps.borrow().len(), 4, "one disconnect notify per connection");
}

// =============================================================================================
// TungsteniteTransport against a local plain-ws server (no network)
// =============================================================================================

async fn serve_once(script: Vec<tokio_tungstenite::tungstenite::Message>) -> (String, tokio::task::JoinHandle<Vec<String>>) {
    use futures_util::{SinkExt, StreamExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let h = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.expect("accept");
        let mut ws = tokio_tungstenite::accept_async(tcp).await.expect("handshake");
        let mut got = Vec::new();
        // read the client's first text frame, then play the script
        if let Some(Ok(tokio_tungstenite::tungstenite::Message::Text(t))) = ws.next().await {
            got.push(t.as_str().to_string());
        }
        for m in script {
            let _ = ws.send(m).await;
        }
        // drain until the client goes away
        while let Some(Ok(m)) = ws.next().await {
            if let tokio_tungstenite::tungstenite::Message::Text(t) = m {
                got.push(t.as_str().to_string());
            }
        }
        got
    });
    (format!("ws://{addr}"), h)
}

#[tokio::test]
async fn tungstenite_transport_text_then_clean_close() {
    use entropy_arb_rs::feeds::TungsteniteConnector;
    use tokio_tungstenite::tungstenite::protocol::frame::{coding::CloseCode, CloseFrame};
    use tokio_tungstenite::tungstenite::Message;
    let (url, server) = serve_once(vec![
        Message::text(r#"{"type":"connected"}"#),
        Message::Ping(vec![1u8].into()),
        Message::binary(br#"{"type":"ping"}"#.to_vec()),
        Message::Close(Some(CloseFrame { code: CloseCode::Normal, reason: "bye".into() })),
    ])
    .await;
    let mut ws = TungsteniteConnector.connect(&url).await.expect("connect");
    ws.send(r#"{"type": "subscribe", "channel": "order_book/4097"}"#.to_string()).await.expect("send");
    assert_eq!(ws.recv().await, Ok(WsRecv::Text(r#"{"type":"connected"}"#.to_string())));
    assert_eq!(ws.recv().await, Ok(WsRecv::Text(r#"{"type":"ping"}"#.to_string())), "ping skipped, binary decoded");
    assert_eq!(ws.recv().await, Ok(WsRecv::ClosedOk), "1000 = ConnectionClosedOK");
    ws.close().await;
    drop(ws);
    let got = server.await.expect("server");
    assert_eq!(got, vec![r#"{"type": "subscribe", "channel": "order_book/4097"}"#.to_string()]);
}

#[tokio::test]
async fn tungstenite_transport_abnormal_close_is_error() {
    use entropy_arb_rs::feeds::TungsteniteConnector;
    use tokio_tungstenite::tungstenite::protocol::frame::{coding::CloseCode, CloseFrame};
    use tokio_tungstenite::tungstenite::Message;
    let (url, server) = serve_once(vec![Message::Close(Some(CloseFrame { code: CloseCode::Error, reason: "keepalive ping timeout".into() }))]).await;
    let mut ws = TungsteniteConnector.connect(&url).await.expect("connect");
    ws.send("hello".to_string()).await.expect("send");
    let e = ws.recv().await.expect_err("1011 must raise");
    assert_eq!(e.0, "received 1011 (internal error) keepalive ping timeout; then sent 1011 (internal error) keepalive ping timeout");
    ws.close().await;
    drop(ws);
    let _ = server.await;
    // connect failure is an Err (-> "ws error: ..." + backoff in the feed)
    assert!(TungsteniteConnector.connect("ws://127.0.0.1:1").await.is_err());
}
