//! Lead-lag unit tests: config/validation, estimator (basis + CCF + leader choice), real-depth cost
//! model, entry gate and the P1..P5 exit priority.

use entropy_arb_rs::config::{self, EnvSource, LeadLagConf, LoadError};
use entropy_arb_rs::lead_lag::cost::{self, CostParams};
use entropy_arb_rs::lead_lag::estimator::{EstimatorSnapshot, LeadLagEstimator};
use entropy_arb_rs::lead_lag::signal::{self, EntryCtx, EntryOutcome};
use entropy_arb_rs::lead_lag::state::{self, ActivePosition, EVENT_HEADER};
use entropy_arb_rs::lead_lag::{BookSample, ExitReason, MarkState, PriceSource, SkipReason};
use entropy_arb_rs::venue::VenueId;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

static SEQ: AtomicUsize = AtomicUsize::new(0);

fn tmp_dir() -> PathBuf {
    let n = SEQ.fetch_add(1, Ordering::SeqCst);
    let d = std::env::temp_dir().join(format!("k_ll-{}-{}", std::process::id(), n));
    std::fs::create_dir_all(&d).expect("mkdir");
    d
}

fn load(yaml: &str) -> Result<config::Config, LoadError> {
    let p = tmp_dir().join("cfg.yaml");
    std::fs::write(&p, yaml).expect("write");
    config::load_config(&p, &EnvSource::None, "ABC", "lighter")
}

fn base_cfg() -> LeadLagConf {
    LeadLagConf::default()
}

fn sample(ts: f64, px: f64) -> BookSample {
    BookSample::new(ts, None, px * 0.99995, 100.0, px * 1.00005, 100.0)
}

// ------------------------------------------------------------------------------------------------
// configuration
// ------------------------------------------------------------------------------------------------

#[test]
fn lead_lag_config_parses_without_thresholds_and_defaults() {
    let cfg = load(
        "\nlead_lag:\n  enabled: true\n  leader_mode: entropy\n  require_empirical_edge: false\n\
         entropy: {taker_fee_bps: 0.9, maker_fee_bps: 0.4}\n",
    )
    .expect("lead_lag config loads");
    assert!(cfg.lead_lag.enabled);
    assert_eq!(cfg.lead_lag.leader_mode, "entropy");
    assert_eq!(cfg.lead_lag.grid_ms, 250);
    assert_eq!(cfg.lead_lag.max_hold_sec, 10.0);
    assert_eq!(cfg.lead_lag.prior_beta, 0.65);
    assert_eq!(cfg.entropy.fee_bps, 0.9);
    assert_eq!(cfg.entropy.maker_fee_bps, 0.4);
    assert_eq!(cfg.midline_bps, 0.0);
}

#[test]
fn lead_lag_config_rejects_bad_values() {
    let e = load("\nlead_lag:\n  enabled: true\n  leader_mode: bogus\n").unwrap_err();
    match e {
        LoadError::Config(e) => assert!(e.0.contains("leader_mode"), "{}", e.0),
        LoadError::Other(e) => panic!("expected ConfigError, got {e}"),
    }
    let e = load("\nlead_lag:\n  enabled: true\n  price_source: vwap\n").unwrap_err();
    match e {
        LoadError::Config(e) => assert!(e.0.contains("price_source"), "{}", e.0),
        LoadError::Other(e) => panic!("expected ConfigError, got {e}"),
    }
    let e = load("\nlead_lag:\n  enabled: true\n  prior_beta: 0.9\n  beta_cap: 0.5\n").unwrap_err();
    match e {
        LoadError::Config(e) => assert!(e.0.contains("prior_beta"), "{}", e.0),
        LoadError::Other(e) => panic!("expected ConfigError, got {e}"),
    }
    // mutually exclusive with single_leg
    let e = load("\nlead_lag:\n  enabled: true\nsingle_leg:\n  enabled: true\n").unwrap_err();
    match e {
        LoadError::Config(e) => assert!(e.0.contains("single_leg"), "{}", e.0),
        LoadError::Other(e) => panic!("expected ConfigError, got {e}"),
    }
}

// ------------------------------------------------------------------------------------------------
// estimator
// ------------------------------------------------------------------------------------------------

fn feed_pair(
    est: &mut LeadLagEstimator,
    cfg: &LeadLagConf,
    entropy: &[f64],
    hedge: &[f64],
    t0: f64,
) {
    for (k, (e, h)) in entropy.iter().zip(hedge.iter()).enumerate() {
        let t = t0 + k as f64 * 0.25;
        est.on_book(VenueId::Entropy, sample(t, *e), cfg);
        est.on_book(VenueId::Hedge, sample(t, *h), cfg);
    }
}

fn random_walk(n: usize, seed: u64, amp_bps: f64) -> (Vec<f64>, Vec<f64>) {
    let mut x = seed;
    let mut px = 100.0;
    let mut prices = Vec::with_capacity(n);
    let mut rets = Vec::with_capacity(n);
    for _ in 0..n {
        x = x
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let u = ((x >> 33) as f64 / (1u64 << 31) as f64) - 1.0; // [-1, 1)
        let r = u * amp_bps;
        rets.push(r);
        px *= 1.0 + r / 1e4;
        prices.push(px);
    }
    (prices, rets)
}

fn delayed_series(rets: &[f64], lag: usize, start: f64) -> Vec<f64> {
    let mut out = Vec::with_capacity(rets.len());
    let mut px = start;
    for k in 0..rets.len() {
        let r = if k >= lag { rets[k - lag] } else { 0.0 };
        px *= 1.0 + r / 1e4;
        out.push(px);
    }
    out
}

#[test]
fn estimator_detects_entropy_leading_hedge() {
    let mut cfg = base_cfg();
    cfg.require_empirical_edge = false;
    cfg.leader_mode = "auto".into();
    cfg.stats_window_sec = 100.0;
    cfg.min_grid_samples = 120;
    cfg.min_basis_samples = 10;
    cfg.grid_ms = 250;
    let (e, rets) = random_walk(400, 7, 8.0);
    let h = delayed_series(&rets, 4, 100.0); // Hedge repeats Entropy 1 s later
    let mut est = LeadLagEstimator::new();
    feed_pair(&mut est, &cfg, &e, &h, 1_000_000.0);
    est.refresh(&cfg, 1_000_000.0 + 399.0 * 0.25);
    let s: EstimatorSnapshot = est.stats;
    assert!(s.llr_eh > 1.3, "llr_eh {} (llr_he {})", s.llr_eh, s.llr_he);
    assert!(s.rho_peak_eh > 0.7, "rho_peak_eh {}", s.rho_peak_eh);
    assert!((s.lag_eh_sec - 1.0).abs() < 0.35, "lag_eh {}", s.lag_eh_sec);
    assert_eq!(est.choose_leader(&cfg, None), Some(VenueId::Entropy));
}

#[test]
fn estimator_detects_hedge_leading_entropy_and_flat_market_has_no_leader() {
    let mut cfg = base_cfg();
    cfg.require_empirical_edge = false;
    cfg.leader_mode = "auto".into();
    cfg.stats_window_sec = 100.0;
    cfg.min_grid_samples = 120;
    cfg.min_basis_samples = 10;
    let (h, rets) = random_walk(400, 11, 8.0);
    let e = delayed_series(&rets, 4, 100.0);
    let mut est = LeadLagEstimator::new();
    feed_pair(&mut est, &cfg, &e, &h, 1_000_000.0);
    est.refresh(&cfg, 1_000_000.0 + 399.0 * 0.25);
    assert!(est.stats.llr_he > 1.3, "llr_he {}", est.stats.llr_he);
    assert_eq!(est.choose_leader(&cfg, None), Some(VenueId::Hedge));

    // A flat market has zero variance in both return series: no lead-lag relation.
    let flat: Vec<f64> = (0..400)
        .map(|k| 1_000_000.0 + k as f64 * 0.25)
        .map(|_| 100.0)
        .collect();
    let flat_t: Vec<f64> = (0..400).map(|k| 1_000_000.0 + k as f64 * 0.25).collect();
    let mut est2 = LeadLagEstimator::new();
    for k in 0..400 {
        est2.on_book(VenueId::Entropy, sample(flat_t[k], flat[k]), &cfg);
        est2.on_book(VenueId::Hedge, sample(flat_t[k], flat[k]), &cfg);
    }
    est2.refresh(&cfg, 1_000_000.0 + 399.0 * 0.25);
    assert_eq!(est2.choose_leader(&cfg, None), None);
}

#[test]
fn structural_basis_is_removed_from_the_dislocation() {
    let mut cfg = base_cfg();
    cfg.price_source = "mid".into();
    cfg.require_empirical_edge = false;
    let mut est = LeadLagEstimator::new();
    // Stable -10 bps basis: Entropy 99.90 vs Hedge 100.00.
    for k in 0..80 {
        let t = 1_000_000.0 + k as f64;
        est.on_book(VenueId::Entropy, sample(t, 99.90), &cfg);
        est.on_book(VenueId::Hedge, sample(t, 100.0), &cfg);
    }
    let b = est.basis_bps().expect("basis");
    assert!((b + 10.0).abs() < 0.05, "basis {b}");
    assert!(est.disloc_bps(VenueId::Entropy, 1).unwrap().abs() < 0.05);
    assert!(est.disloc_bps(VenueId::Entropy, -1).unwrap().abs() < 0.05);
    // Entropy jumps +8 bps relative to the structural basis: residual dislocation ≈ +8.
    est.on_book(VenueId::Entropy, sample(1_000_080.5, 99.90 * 1.0008), &cfg);
    est.on_book(VenueId::Hedge, sample(1_000_080.5, 100.0), &cfg);
    let d = est.disloc_bps(VenueId::Entropy, 1).expect("disloc");
    assert!((d - 8.0).abs() < 0.05, "disloc {d}");
}

// ------------------------------------------------------------------------------------------------
// cost model
// ------------------------------------------------------------------------------------------------

fn cost_cfg() -> LeadLagConf {
    let mut c = base_cfg();
    c.latency_slip_buffer_bps = 0.0;
    c.entry_slippage_bps = 2.0;
    c.min_net_edge_bps = 2.0;
    c.take_fraction = 1.0;
    c.beta_cap = 1.0;
    c
}

#[test]
fn cost_model_charges_spread_depth_and_no_double_fee() {
    let cfg = cost_cfg();
    let asks = vec![(100.0, 1.0), (100.1, 10.0)];
    let bids = vec![(99.99, 2.0), (99.90, 10.0)];
    let round = |px: f64, up: bool| {
        let grid = 0.01;
        if up {
            (px / grid).ceil() * grid
        } else {
            (px / grid).floor() * grid
        }
    };
    let p = CostParams {
        cfg: &cfg,
        side: 1,
        asks: &asks,
        bids: &bids,
        entry_fee_bps: 0.0,
        exit_fee_bps: 0.0,
        beta: 1.0,
        disloc_bps: 10.0,
        notional_cap: 10_000.0,
        size_step: 0.01,
        min_base: 0.01,
        min_notional: 1.0,
        px_round: &round,
    };
    let (plan, _) = cost::plan_lead_lag(&p);
    let plan = plan.expect("plan");
    assert!((plan.qty - 1.0).abs() < 1e-9, "qty {}", plan.qty);
    // econ = 99.99 * 1.001 / (1 + 0.0002) = 100.0700...
    // net = 99.99 * (1 + 10bp) - 100 = +0.08999 USD on a 100 USD notional = 8.999 bps.
    assert!((plan.cost.entry_vwap - 100.0).abs() < 1e-9);
    assert!((plan.cost.exit_vwap_now - 99.99).abs() < 1e-9);
    assert!(
        (plan.cost.net_bps - 8.999).abs() < 1e-6,
        "net {}",
        plan.cost.net_bps
    );
    assert!((plan.cost.book_rt_cost_bps - ((100.0 / 99.99 - 1.0) * 1e4)).abs() < 1e-6);
    assert!(plan.limit_px <= 100.02 + 1e-9 && plan.limit_px >= 100.0);
}

#[test]
fn cost_model_rejects_a_thin_or_costly_book() {
    let cfg = cost_cfg();
    // 1 bp of spread and 10 bps of depth impact on entry/exit: no edge left.
    let asks = vec![(100.0, 0.05), (100.5, 100.0)];
    let bids = vec![(99.99, 0.05), (99.5, 100.0)];
    let round = |px: f64, _up: bool| px;
    let p = CostParams {
        cfg: &cfg,
        side: 1,
        asks: &asks,
        bids: &bids,
        entry_fee_bps: 5.0,
        exit_fee_bps: 5.0,
        beta: 0.65,
        disloc_bps: 3.0,
        notional_cap: 50.0,
        size_step: 0.01,
        min_base: 0.01,
        min_notional: 1.0,
        px_round: &round,
    };
    let (plan, why) = cost::plan_lead_lag(&p);
    assert!(plan.is_none());
    assert!(
        matches!(
            why,
            SkipReason::InsufficientNetEdge | SkipReason::BelowMinNotional
        ),
        "{why:?}"
    );
}

#[test]
fn mark_net_bps_walks_the_real_close_side() {
    let bids = vec![(99.99, 0.5), (99.90, 10.0)];
    let asks = vec![(100.01, 10.0)];
    // Long 1.0 closes on bids: VWAP = (0.5*99.99 + 0.5*99.90)/1 = 99.945 -> -5.5 bps before fees.
    let m = cost::mark_net_bps(1, 100.0, 1.0, 0.0, 0.0, &bids, &asks);
    assert!((m + 5.5).abs() < 1e-6, "mark {m}");
}

// ------------------------------------------------------------------------------------------------
// signal
// ------------------------------------------------------------------------------------------------

fn good_ctx() -> EntryCtx {
    EntryCtx {
        leader_delta_bps: 10.0,
        vol_lead_bps: 2.0,
        leader_retrace_bps: 1.0,
        follower_delta_bps: 1.0,
        disloc_bps: 6.0,
        leader_spread_bps: 1.0,
        follower_spread_bps: 1.0,
        leader_fresh: true,
        follower_fresh: true,
        empirical_ok: true,
        ..Default::default()
    }
}

#[test]
fn entry_gate_arms_then_goes_after_persistence() {
    let cfg = base_cfg();
    let ctx = good_ctx();
    assert_eq!(
        signal::evaluate_entry(&cfg, &ctx, 100.0, None),
        EntryOutcome::Arm
    );
    assert_eq!(
        signal::evaluate_entry(&cfg, &ctx, 100.05, Some(100.0)),
        EntryOutcome::Arm
    );
    assert_eq!(
        signal::evaluate_entry(&cfg, &ctx, 100.2, Some(100.0)),
        EntryOutcome::Go
    );
}

#[test]
fn entry_gate_returns_the_exact_skip_reason() {
    let cfg = base_cfg();
    let mut c = good_ctx();
    c.leader_fresh = false;
    assert_eq!(
        signal::evaluate_entry(&cfg, &c, 100.0, Some(0.0)),
        EntryOutcome::Skip(SkipReason::StaleLeader)
    );
    let mut c = good_ctx();
    c.follower_spread_bps = 20.0;
    assert_eq!(
        signal::evaluate_entry(&cfg, &c, 100.0, Some(0.0)),
        EntryOutcome::Skip(SkipReason::FollowerSpread)
    );
    let mut c = good_ctx();
    c.empirical_ok = false;
    assert_eq!(
        signal::evaluate_entry(&cfg, &c, 100.0, Some(0.0)),
        EntryOutcome::Skip(SkipReason::EmpiricalEdge)
    );
    let mut c = good_ctx();
    c.leader_delta_bps = 3.0;
    assert_eq!(
        signal::evaluate_entry(&cfg, &c, 100.0, Some(0.0)),
        EntryOutcome::Skip(SkipReason::NoImpulse)
    );
    let mut c = good_ctx();
    c.vol_lead_bps = 10.0;
    assert_eq!(
        signal::evaluate_entry(&cfg, &c, 100.0, Some(0.0)),
        EntryOutcome::Skip(SkipReason::LowZScore)
    );
    let mut c = good_ctx();
    c.leader_delta_bps = 100.0; // keep the Z-score gate happy so the volatility gate is the reason
    c.vol_lead_bps = 50.0;
    assert_eq!(
        signal::evaluate_entry(&cfg, &c, 100.0, Some(0.0)),
        EntryOutcome::Skip(SkipReason::Volatility)
    );
    let mut c = good_ctx();
    c.disloc_bps = 3.0;
    assert_eq!(
        signal::evaluate_entry(&cfg, &c, 100.0, Some(0.0)),
        EntryOutcome::Skip(SkipReason::LowDislocation)
    );
    let mut c = good_ctx();
    c.follower_delta_bps = 5.0;
    assert_eq!(
        signal::evaluate_entry(&cfg, &c, 100.0, Some(0.0)),
        EntryOutcome::Skip(SkipReason::FollowerCaughtUp)
    );
    let mut c = good_ctx();
    c.leader_retrace_bps = 4.0;
    assert_eq!(
        signal::evaluate_entry(&cfg, &c, 100.0, Some(0.0)),
        EntryOutcome::Skip(SkipReason::LeaderRetrace)
    );
}

fn pos() -> ActivePosition {
    ActivePosition {
        id: 1,
        follower: VenueId::Hedge,
        leader: VenueId::Entropy,
        side: 1,
        qty: 1.0,
        entry_px: 100.0,
        entry_ts: 1_000.0,
        entry_fee_bps: 0.0,
        leader_entry_mid: 100.0,
        leader_peak_mid: 100.1,
        basis_at_entry_bps: 0.0,
        expected_move_bps: 10.0,
        peak_mark_net_bps: 0.0,
        exit_attempts: 0,
        last_exit_attempt_ts: 0.0,
        tau_at_entry_sec: 1.0,
        realized_net_usd: 0.0,
        realized_fee_usd: 0.0,
        entry_leader_move_bps: 10.0,
        entry_disloc_bps: 6.0,
        entry_beta: 0.65,
        entry_exp_net_bps: 5.0,
        entry_book_rt_cost_bps: 2.0,
    }
}

fn mark(now: f64) -> MarkState {
    MarkState {
        now,
        hold_sec: now - 1_000.0,
        mark_net_bps: 0.0,
        disloc_bps: 6.0,
        leader_pnl_bps: 5.0,
        leader_retrace_bps: 0.0,
        leader_stale: false,
        emergency: false,
        risk_hard: false,
        expected_move_bps: 10.0,
    }
}

#[test]
fn exit_priority_is_strict() {
    let cfg = base_cfg();
    let p = pos();
    // P1 beats P3/P4 even with a profitable mark.
    let mut m = mark(1_001.0);
    m.mark_net_bps = 20.0;
    m.emergency = true;
    assert_eq!(
        signal::evaluate_exit(&cfg, &p, &m),
        Some(ExitReason::EmergencyCircuit)
    );
    m.emergency = false;
    m.leader_stale = true;
    assert_eq!(
        signal::evaluate_exit(&cfg, &p, &m),
        Some(ExitReason::LeaderStale)
    );
    // P2 reversal beats a profitable mark and the hard stop.
    m.leader_stale = false;
    m.leader_pnl_bps = -4.0;
    assert_eq!(
        signal::evaluate_exit(&cfg, &p, &m),
        Some(ExitReason::LeaderReversal)
    );
    // P3
    m.leader_pnl_bps = 5.0;
    m.mark_net_bps = -9.0;
    assert_eq!(
        signal::evaluate_exit(&cfg, &p, &m),
        Some(ExitReason::AdverseStop)
    );
    // P4
    m.mark_net_bps = 8.0; // target = 0.75 * 10 = 7.5
    assert_eq!(
        signal::evaluate_exit(&cfg, &p, &m),
        Some(ExitReason::TakeProfit)
    );
    // P5
    m.mark_net_bps = 0.0;
    m.disloc_bps = 6.0;
    let m5 = MarkState {
        hold_sec: 11.0,
        ..m
    };
    assert_eq!(
        signal::evaluate_exit(&cfg, &p, &m5),
        Some(ExitReason::TimeoutExit)
    );
    // no exit
    let m0 = MarkState {
        hold_sec: 1.0,
        mark_net_bps: 0.0,
        disloc_bps: 6.0,
        ..mark(1_001.0)
    };
    assert_eq!(signal::evaluate_exit(&cfg, &p, &m0), None);
}

#[test]
fn disloc_vanish_and_trailing_are_ordered() {
    let cfg = base_cfg();
    let mut p = pos();
    let mut m = mark(1_001.0);
    m.disloc_bps = 0.2;
    m.mark_net_bps = 0.5; // below min_tp
    assert_eq!(
        signal::evaluate_exit(&cfg, &p, &m),
        Some(ExitReason::DislocVanish)
    );
    // Trailing: peak 5, now 2.5, dislocation still wide so neither TP path fires.
    p.peak_mark_net_bps = 5.0;
    m.disloc_bps = 6.0;
    m.mark_net_bps = 2.5;
    assert_eq!(
        signal::evaluate_exit(&cfg, &p, &m),
        Some(ExitReason::TrailingTP)
    );
}

#[test]
fn signal_persist_zero_goes_on_the_first_qualifying_evaluation() {
    let mut cfg = base_cfg();
    cfg.signal_persist_sec = 0.0;
    assert_eq!(
        signal::evaluate_entry(&cfg, &good_ctx(), 100.0, None),
        EntryOutcome::Go
    );
}

#[test]
fn background_volatility_lets_a_single_jump_pass_the_zscore_gate() {
    let mut cfg = base_cfg();
    cfg.require_empirical_edge = false;
    cfg.stats_window_sec = 100.0;
    cfg.min_grid_samples = 120;
    cfg.grid_ms = 250;
    let mut est = LeadLagEstimator::new();
    let t0 = 1_000_000.0;
    // 100 s of +/-2 bps background noise on the leader; the follower stays flat.
    let mut e = 100.0;
    for k in 0..=400 {
        if k > 0 {
            let r = if k % 2 == 0 { 2.0 } else { -2.0 };
            e *= 1.0 + r / 1e4;
        }
        let t = t0 + k as f64 * 0.25;
        est.on_book(VenueId::Entropy, sample(t, e), &cfg);
        est.on_book(VenueId::Hedge, sample(t, 100.0), &cfg);
    }
    // A single large jump on the final sample.
    let t = t0 + 401.0 * 0.25;
    est.on_book(VenueId::Entropy, sample(t, e * 1.001), &cfg);
    est.on_book(VenueId::Hedge, sample(t, 100.0), &cfg);
    est.refresh(&cfg, t);

    let vol = est.stats.vol_entropy_bps;
    // ~2 bps per 250 ms step over a 1 s horizon => ~4 bps. The buggy tail-window std yields ~10.
    assert!(vol > 0.0 && vol < 6.0, "background vol {vol}");
    let mut ctx = good_ctx();
    ctx.leader_delta_bps = 10.0;
    ctx.vol_lead_bps = vol;
    assert!(
        !matches!(
            signal::evaluate_entry(&cfg, &ctx, t, None),
            EntryOutcome::Skip(SkipReason::LowZScore)
        ),
        "a 10 bps impulse must pass z >= 1.5 against ~4 bps background vol"
    );
}

#[test]
fn cold_start_does_not_backfill_prehistory_or_warm_the_grid() {
    let cfg = base_cfg();
    let mut est = LeadLagEstimator::new();
    let t0 = 1_000_000.0;
    for k in 0..=4 {
        let t = t0 + k as f64 * 0.25;
        est.on_book(VenueId::Entropy, sample(t, 100.0), &cfg);
        est.on_book(VenueId::Hedge, sample(t, 100.0), &cfg);
    }
    // Pre-history has no answer (the old fallback returned the oldest price).
    assert!(est.price_at(VenueId::Entropy, t0 - 1.0, PriceSource::Mid).is_none());
    // Only the 1 s of real overlap contributes grid returns; the 300 s window is not fast-forwarded.
    est.refresh(&cfg, t0 + 1.0);
    assert!(est.stats.grid_samples > 0, "1 s of data gives some returns");
    assert!(
        est.stats.grid_samples < 10,
        "grid_samples {} must not jump to the window size",
        est.stats.grid_samples
    );
    assert!(!est.warm(&cfg), "1 s of data must not satisfy min_grid_samples=120");
}

#[test]
fn price_source_micro_is_size_weighted() {
    let s = BookSample::new(0.0, None, 100.0, 900.0, 100.1, 100.0);
    // A heavy bid is upward pressure: the size-weighted price leans toward the ask.
    assert!(s.micro() > s.mid());
    assert!(s.px(PriceSource::Micro) > s.px(PriceSource::Mid));
}

#[test]
fn exchange_time_alignment_tracks_feed_age_and_neutralizes_delay_illusion() {
    let mut cfg = base_cfg();
    cfg.grid_ms = 250;
    cfg.min_grid_samples = 60;
    cfg.min_basis_samples = 10;
    cfg.stats_refresh_sec = 5.0;
    cfg.require_empirical_edge = true;

    let (prices, _) = random_walk(400, 777, 10.0);
    let mut est = LeadLagEstimator::new();
    let t0 = 1_700_000_000.0;
    for (k, &px) in prices.iter().enumerate() {
        let ex_t = t0 + k as f64 * 0.25;
        // Lighter arrives ~3ms after exchange time; HL arrives 225ms (300ms in the upper tail) after exchange time.
        let hl_age = if k % 7 == 0 { 0.300 } else { 0.225 };
        let h_sample = BookSample::new(ex_t + 0.003, Some(ex_t), px * 0.99995, 50.0, px * 1.00005, 50.0);
        let e_sample = BookSample::new(ex_t + hl_age, Some(ex_t), px * 0.99995, 50.0, px * 1.00005, 50.0);
        est.on_book(VenueId::Hedge, h_sample, &cfg);
        est.on_book(VenueId::Entropy, e_sample, &cfg);
    }
    est.refresh(&cfg, t0 + 110.0);
    let leader = est.choose_leader(&cfg, None);
    assert_eq!(leader, None, "identical exchange-time paths with 225ms HL feed delay must not pick a leader; stats={:?}", est.stats);
    assert!((est.stats.llr_eh - 1.0).abs() < 1e-6 && (est.stats.llr_he - 1.0).abs() < 1e-6);
    assert!((est.stats.feed_age_entropy_p50_ms - 225.0).abs() < 1.0, "got {}", est.stats.feed_age_entropy_p50_ms);
    assert!((est.stats.feed_age_entropy_p90_ms - 300.0).abs() < 1.0, "got {}", est.stats.feed_age_entropy_p90_ms);
    assert!((est.stats.feed_age_hedge_p50_ms - 3.0).abs() < 1.0, "got {}", est.stats.feed_age_hedge_p50_ms);
}

#[test]
fn latency_aware_entry_gates_and_empirical_post_latency_capture() {
    let mut cfg = base_cfg();
    assert_eq!(cfg.entropy_order_latency_ms, 150.0);
    assert_eq!(cfg.hedge_order_latency_ms, 305.0);
    cfg.signal_persist_sec = 0.0;

    let base_ctx = EntryCtx {
        leader_delta_bps: 10.0,
        vol_lead_bps: 3.0,
        leader_retrace_bps: 0.0,
        follower_delta_bps: 0.0,
        disloc_bps: 10.0,
        leader_spread_bps: 1.0,
        follower_spread_bps: 1.0,
        leader_fresh: true,
        follower_fresh: true,
        empirical_ok: true,
        catchup_lag_sec: 0.25,
        exec_latency_sec: 0.375,
        expected_remaining_move_bps: 8.0,
        min_required_move_bps: 4.0,
    };
    // catch-up lag (250ms) <= exec_latency (375ms) -> LatencyTooHigh
    assert_eq!(
        signal::evaluate_entry(&cfg, &base_ctx, 100.0, None),
        EntryOutcome::Skip(SkipReason::LatencyTooHigh)
    );

    // catch-up lag (500ms) > exec_latency (375ms), but remaining move (2.0 bps) < required (4.0 bps) -> EdgeGoneAfterLatency
    let mut gone = base_ctx;
    gone.catchup_lag_sec = 0.50;
    gone.expected_remaining_move_bps = 2.0;
    assert_eq!(
        signal::evaluate_entry(&cfg, &gone, 100.0, None),
        EntryOutcome::Skip(SkipReason::EdgeGoneAfterLatency)
    );

    // catch-up lag (1.0s) > exec_latency (375ms) and remaining move (6.0 bps) >= required (4.0 bps) -> Go
    let mut ok = base_ctx;
    ok.catchup_lag_sec = 1.0;
    ok.expected_remaining_move_bps = 6.0;
    assert_eq!(
        signal::evaluate_entry(&cfg, &ok, 100.0, None),
        EntryOutcome::Go
    );

    // R1: unknown catch-up lag (0.0) fails closed with LatencyUnknown when require_empirical_edge=true,
    // and fails open (keeps legacy behaviour) when require_empirical_edge=false.
    let mut unknown = base_ctx;
    unknown.catchup_lag_sec = 0.0;
    let mut cfg_emp = cfg.clone();
    cfg_emp.require_empirical_edge = true;
    assert_eq!(
        signal::evaluate_entry(&cfg_emp, &unknown, 100.0, None),
        EntryOutcome::Skip(SkipReason::LatencyUnknown)
    );
    assert_eq!(SkipReason::LatencyUnknown.as_str(), "latency_unknown");
    let mut cfg_no_emp = cfg.clone();
    cfg_no_emp.require_empirical_edge = false;
    assert_eq!(
        signal::evaluate_entry(&cfg_no_emp, &unknown, 100.0, None),
        EntryOutcome::Go
    );

    // Empirical follow-through probe: follower catches up at 200ms (< exec_latency 253ms) -> post-latency beta == 0, hit == false!
    let mut ecfg = base_cfg();
    ecfg.grid_ms = 200;
    ecfg.stats_window_sec = 60.0;
    ecfg.min_grid_samples = 20;
    ecfg.min_basis_samples = 5;
    ecfg.empirical_horizon_sec = 2.0;
    ecfg.min_impulse_samples = 1;
    ecfg.entropy_order_latency_ms = 150.0;
    ecfg.signal_persist_sec = 0.10;
    ecfg.min_impulse_bps = 5.0;
    ecfg.min_disloc_bps = 4.0;
    let mut est = LeadLagEstimator::new();
    let t0 = 1_700_000_000.0;
    // Warm up 20s with HL feed age = 225ms, Hedge feed age = 3ms:
    // exchange-time exec_latency(Hedge) = 3 + 100 + 150 = 253ms; view_latency(Entropy) = 225 + 150 = 375ms.
    for k in 0..100 {
        let t = t0 + k as f64 * 0.2;
        let px = 100.0 + (k % 2) as f64 * 0.001;
        est.on_book(VenueId::Hedge, BookSample::new(t + 0.003, Some(t), px * 0.99995, 50.0, px * 1.00005, 50.0), &ecfg);
        est.on_book(VenueId::Entropy, BookSample::new(t + 0.225, Some(t), px * 0.99995, 50.0, px * 1.00005, 50.0), &ecfg);
    }
    est.refresh(&ecfg, t0 + 20.5);
    assert!((est.exec_latency_sec(VenueId::Hedge, &ecfg) - 0.253).abs() < 0.01);
    assert!((est.view_latency_sec(VenueId::Entropy, &ecfg) - 0.375).abs() < 0.01);

    // Force Hedge as leader and trigger a +12 bps impulse on Hedge at t_imp = t0 + 21.0,
    // with HL catching up 200ms later (at t_imp + 0.20, BEFORE t_imp + 0.253!).
    est.stats.leader = Some(VenueId::Hedge);
    let t_imp = t0 + 21.0;
    let p0 = 100.0;
    let p1 = 100.12;
    est.on_book(VenueId::Hedge, BookSample::new(t_imp + 0.003, Some(t_imp), p1 * 0.99995, 50.0, p1 * 1.00005, 50.0), &ecfg);
    // HL is still at p0 at t_imp, then ALREADY jumps to p1 at t_imp + 0.20 (< exec_latency 0.253), and stays flat through horizon!
    est.on_book(VenueId::Entropy, BookSample::new(t_imp + 0.225, Some(t_imp), p0 * 0.99995, 50.0, p0 * 1.00005, 50.0), &ecfg);
    for step in 1..=12 {
        let t = t_imp + step as f64 * 0.2;
        est.on_book(VenueId::Hedge, BookSample::new(t + 0.003, Some(t), p1 * 0.99995, 50.0, p1 * 1.00005, 50.0), &ecfg);
        est.on_book(VenueId::Entropy, BookSample::new(t + 0.225, Some(t), p1 * 0.99995, 50.0, p1 * 1.00005, 50.0), &ecfg);
    }
    assert!(est.stats.impulse_samples >= 1, "expected settled probe");
    assert!(est.stats.beta < 0.05, "catch-up at 200ms < 253ms exec_latency must yield ~0 post-latency beta, got {}", est.stats.beta);
    assert_eq!(est.stats.hit_rate, 0.0, "catch-up before exec_latency must not count as a hit");
}

#[test]
fn feed_age_priors_apply_until_min_feed_age_samples_then_switch_to_measured_p50() {
    let cfg = base_cfg();
    assert_eq!(cfg.entropy_feed_age_prior_ms, 225.0);
    assert_eq!(cfg.hedge_feed_age_prior_ms, 5.0);
    assert_eq!(cfg.min_feed_age_samples, 50);

    let mut est = LeadLagEstimator::new();
    // 0 samples: uses configured priors.
    // exec_latency(leader): Entropy -> 225 + 100 + 305 = 630ms; Hedge -> 5 + 100 + 150 = 255ms.
    // view_latency(follower): Entropy -> 225 + 150 = 375ms; Hedge -> 5 + 305 = 310ms.
    assert!((est.exec_latency_sec(VenueId::Entropy, &cfg) - 0.630).abs() < 1e-9);
    assert!((est.exec_latency_sec(VenueId::Hedge, &cfg) - 0.255).abs() < 1e-9);
    assert!((est.view_latency_sec(VenueId::Entropy, &cfg) - 0.375).abs() < 1e-9);
    assert!((est.view_latency_sec(VenueId::Hedge, &cfg) - 0.310).abs() < 1e-9);

    // 49 samples (< min_feed_age_samples = 50) at 100ms on Entropy: still uses 225ms prior.
    let t0 = 1_700_000_000.0;
    for k in 0..49 {
        let t = t0 + k as f64 * 0.2;
        est.on_book(
            VenueId::Entropy,
            BookSample::new(t + 0.100, Some(t), 99.99, 50.0, 100.01, 50.0),
            &cfg,
        );
    }
    assert!(
        (est.exec_latency_sec(VenueId::Entropy, &cfg) - 0.630).abs() < 1e-9,
        "below min_feed_age_samples must keep prior, got {}",
        est.exec_latency_sec(VenueId::Entropy, &cfg)
    );
    assert!(
        (est.view_latency_sec(VenueId::Entropy, &cfg) - 0.375).abs() < 1e-9,
        "below min_feed_age_samples must keep view prior, got {}",
        est.view_latency_sec(VenueId::Entropy, &cfg)
    );

    // 50th sample arrives at 100ms -> switches to measured p50 (exec: 100 + 100 + 305 = 505ms; view: 100 + 150 = 250ms).
    let t50 = t0 + 49.0 * 0.2;
    est.on_book(
        VenueId::Entropy,
        BookSample::new(t50 + 0.100, Some(t50), 99.99, 50.0, 100.01, 50.0),
        &cfg,
    );
    assert!(
        (est.exec_latency_sec(VenueId::Entropy, &cfg) - 0.505).abs() < 1e-5,
        "at min_feed_age_samples must switch to measured p50, got {}",
        est.exec_latency_sec(VenueId::Entropy, &cfg)
    );
    assert!(
        (est.view_latency_sec(VenueId::Entropy, &cfg) - 0.250).abs() < 1e-5,
        "at min_feed_age_samples must switch view latency to measured p50, got {}",
        est.view_latency_sec(VenueId::Entropy, &cfg)
    );
    // Hedge still has 0 samples -> still uses 5ms prior.
    assert!((est.exec_latency_sec(VenueId::Hedge, &cfg) - 0.255).abs() < 1e-9);
    assert!((est.view_latency_sec(VenueId::Hedge, &cfg) - 0.310).abs() < 1e-9);

    // Config validation rejects negative priors and min_feed_age_samples < 1.
    for bad in [
        "lead_lag:\n  enabled: true\n  entropy_feed_age_prior_ms: -1\n",
        "lead_lag:\n  enabled: true\n  hedge_feed_age_prior_ms: -5\n",
        "lead_lag:\n  enabled: true\n  min_feed_age_samples: 0\n",
    ] {
        let root = entropy_arb_rs::config::parse_yaml_py(bad).unwrap();
        assert!(
            entropy_arb_rs::config::lead_lag_conf(root.get("lead_lag")).is_err(),
            "expected error for:\n{bad}"
        );
    }
}

#[test]
fn m1_exchange_time_exec_latency_probe_entry_and_tau_gate() {
    let mut cfg = base_cfg();
    cfg.grid_ms = 200;
    cfg.stats_window_sec = 60.0;
    cfg.min_grid_samples = 20;
    cfg.min_basis_samples = 5;
    cfg.empirical_horizon_sec = 2.0;
    cfg.min_impulse_samples = 1;
    cfg.signal_persist_sec = 0.10;
    cfg.entropy_order_latency_ms = 150.0;
    cfg.min_impulse_bps = 5.0;
    cfg.min_disloc_bps = 4.0;
    cfg.min_impulse_zscore = 1.5;

    let mut est = LeadLagEstimator::new();
    let t0 = 1_700_000_000.0;
    // Warm up 60 samples (>= min_feed_age_samples = 50): Entropy feed age = 300ms, Hedge feed age = 3ms.
    for k in 0..80 {
        let t = t0 + k as f64 * 0.25;
        let px = 100.0 + (k % 2) as f64 * 0.001;
        est.on_book(
            VenueId::Hedge,
            BookSample::new(t + 0.003, Some(t), px * 0.99995, 50.0, px * 1.00005, 50.0),
            &cfg,
        );
        est.on_book(
            VenueId::Entropy,
            BookSample::new(t + 0.300, Some(t), px * 0.99995, 50.0, px * 1.00005, 50.0),
            &cfg,
        );
    }
    est.refresh(&cfg, t0 + 21.0);

    // (a) Hedge leads: exec_latency = 3ms (Hedge feed age) + 100ms (persist) + 150ms (Entropy order) = 0.253s.
    let exec_lat = est.exec_latency_sec(VenueId::Hedge, &cfg);
    assert!(
        (exec_lat - 0.253).abs() < 1e-4,
        "expected exec_latency ≈ 0.253s, got {exec_lat}"
    );
    // Diagnostic view latency still reflects follower feed age + order latency = 300ms + 150ms = 0.450s.
    assert!(
        (est.view_latency_sec(VenueId::Entropy, &cfg) - 0.450).abs() < 1e-4,
        "expected view_latency ≈ 0.450s, got {}",
        est.view_latency_sec(VenueId::Entropy, &cfg)
    );

    // (b) Probe follow_entry is anchored at t0 + 0.253s:
    // At t_imp, Hedge jumps +12 bps (100.00 -> 100.12).
    // Entropy is 100.00 at t_imp, moves halfway to 100.06 (+6 bps) at t_imp + 0.25s (<= 0.253s),
    // and finishes catching up to 100.12 (+12 bps) at t_imp + 0.30s (> 0.253s, < old view latency 0.450s).
    // Thus follow_entry must be 100.06, leaving ~6 bps post-latency move -> beta ≈ 0.50 (NOT 0.0 from 0.450s).
    est.stats.leader = Some(VenueId::Hedge);
    let t_imp = t0 + 22.0;
    let mk = |t: f64, age: f64, px: f64| {
        BookSample::new(t + age, Some(t), px * 0.99995, 50.0, px * 1.00005, 50.0)
    };
    est.on_book(VenueId::Hedge, mk(t_imp, 0.003, 100.12), &cfg);
    est.on_book(VenueId::Entropy, mk(t_imp, 0.300, 100.00), &cfg);
    est.on_book(VenueId::Entropy, mk(t_imp + 0.25, 0.300, 100.06), &cfg);
    est.on_book(VenueId::Entropy, mk(t_imp + 0.30, 0.300, 100.12), &cfg);
    // Advance both to horizon (t_imp + 2.0s) at 100.12.
    for step in 2..=10 {
        let t = t_imp + step as f64 * 0.25;
        est.on_book(VenueId::Hedge, mk(t, 0.003, 100.12), &cfg);
        est.on_book(VenueId::Entropy, mk(t, 0.300, 100.12), &cfg);
    }
    assert_eq!(est.stats.impulse_samples, 1, "expected 1 settled probe");
    assert!(
        (est.stats.beta - 0.50).abs() < 0.03,
        "follow_entry at t0+0.253s should yield beta ≈ 0.50, got {}",
        est.stats.beta
    );

    // (c) With exec_latency ≈ 0.253s: tau = 0.35s does NOT trigger LatencyTooHigh, while tau = 0.20s DOES.
    let mut ctx = good_ctx();
    ctx.exec_latency_sec = exec_lat;
    ctx.expected_remaining_move_bps = 6.0;
    ctx.min_required_move_bps = 4.0;
    ctx.catchup_lag_sec = 0.35;
    assert_eq!(
        signal::evaluate_entry(&cfg, &ctx, 100.2, Some(100.0)),
        EntryOutcome::Go,
        "tau=0.35s > exec_latency=0.253s must not trigger LatencyTooHigh"
    );
    ctx.catchup_lag_sec = 0.20;
    assert_eq!(
        signal::evaluate_entry(&cfg, &ctx, 100.2, Some(100.0)),
        EntryOutcome::Skip(SkipReason::LatencyTooHigh),
        "tau=0.20s <= exec_latency=0.253s must trigger LatencyTooHigh"
    );
}

#[test]
fn m2_register_probe_enforces_full_disloc_and_zscore_gates() {
    let mut cfg = base_cfg();
    cfg.grid_ms = 250;
    cfg.stats_window_sec = 60.0;
    cfg.min_grid_samples = 20;
    cfg.min_basis_samples = 5;
    cfg.empirical_horizon_sec = 2.0;
    cfg.min_impulse_samples = 1;
    cfg.min_impulse_bps = 5.0;
    cfg.min_disloc_bps = 4.0;
    cfg.min_impulse_zscore = 1.5;
    cfg.vol_floor_bps = 1.0;

    let mk = |t: f64, age: f64, px: f64| {
        BookSample::new(t + age, Some(t), px * 0.99995, 50.0, px * 1.00005, 50.0)
    };

    // Case 1: below full min_disloc_bps (disloc = 3 bps, which was >= 0.5 * 4.0 under the old rule)
    // must NOT register a probe even when mv >= min_impulse_bps and z >= min_impulse_zscore.
    let mut est1 = LeadLagEstimator::new();
    let t0 = 1_700_000_000.0;
    for k in 0..80 {
        let t = t0 + k as f64 * 0.25;
        let px = 100.0 + (k % 2) as f64 * 0.0005; // tiny vol (~0.1 bps)
        est1.on_book(VenueId::Hedge, mk(t, 0.003, px), &cfg);
        est1.on_book(VenueId::Entropy, mk(t, 0.225, px), &cfg);
    }
    est1.refresh(&cfg, t0 + 21.0);
    est1.stats.leader = Some(VenueId::Hedge);
    let t_imp = t0 + 22.0;
    // Follower moves +3 bps, leader moves +6 bps -> disloc ≈ 3.0 bps (< 4.0), mv = 6.0 (>= 5.0), z ≈ 6.0 (>= 1.5).
    est1.on_book(VenueId::Entropy, mk(t_imp, 0.225, 100.03), &cfg);
    est1.on_book(VenueId::Hedge, mk(t_imp, 0.003, 100.06), &cfg);
    for step in 1..=10 {
        let t = t_imp + step as f64 * 0.25;
        est1.on_book(VenueId::Hedge, mk(t, 0.003, 100.06), &cfg);
        est1.on_book(VenueId::Entropy, mk(t, 0.225, 100.06), &cfg);
    }
    assert_eq!(
        est1.stats.impulse_samples, 0,
        "probe with disloc < min_disloc_bps must not be registered"
    );

    // Case 2: below min_impulse_zscore (mv = 6 bps, disloc = 6 bps, but background vol ≈ 6 bps -> z ≈ 1.0 < 1.5)
    // must NOT register a probe; a subsequent +12 bps jump (z ≈ 2.0 >= 1.5) MUST register one.
    let mut est2 = LeadLagEstimator::new();
    let mut px = 100.0;
    for k in 0..80 {
        if k > 0 {
            let r = if k % 2 == 0 { 3.0 } else { -3.0 }; // 3 bps per 250ms => ~6 bps scaled to 1s
            px *= 1.0 + r / 1e4;
        }
        let t = t0 + k as f64 * 0.25;
        est2.on_book(VenueId::Hedge, mk(t, 0.003, px), &cfg);
        est2.on_book(VenueId::Entropy, mk(t, 0.225, px), &cfg);
    }
    est2.refresh(&cfg, t0 + 21.0);
    assert!(
        est2.stats.vol_hedge_bps > 5.0 && est2.stats.vol_hedge_bps < 7.0,
        "expected ~6 bps leader vol, got {}",
        est2.stats.vol_hedge_bps
    );
    est2.stats.leader = Some(VenueId::Hedge);
    // Low-z impulse: +6 bps (z ≈ 1.0 < 1.5), disloc = 6 bps (>= 4.0) -> rejected.
    let t_low_z = t0 + 22.0;
    est2.on_book(VenueId::Hedge, mk(t_low_z, 0.003, px * 1.0006), &cfg);
    for step in 1..=10 {
        let t = t_low_z + step as f64 * 0.25;
        est2.on_book(VenueId::Hedge, mk(t, 0.003, px * 1.0006), &cfg);
        est2.on_book(VenueId::Entropy, mk(t, 0.225, px * 1.0006), &cfg);
    }
    assert_eq!(
        est2.stats.impulse_samples, 0,
        "probe with z < min_impulse_zscore must not be registered"
    );

    // Control: +15 bps jump (z > 2.0 >= 1.5, disloc ≈ 15 bps >= 4.0) -> registered and settled.
    let p_base = px * 1.0006;
    let t_hi_z = t_low_z + 4.0;
    est2.on_book(VenueId::Hedge, mk(t_hi_z, 0.003, p_base * 1.0015), &cfg);
    est2.on_book(VenueId::Entropy, mk(t_hi_z, 0.225, p_base), &cfg);
    for step in 1..=10 {
        let t = t_hi_z + step as f64 * 0.25;
        est2.on_book(VenueId::Hedge, mk(t, 0.003, p_base * 1.0015), &cfg);
        est2.on_book(VenueId::Entropy, mk(t, 0.225, p_base * 1.0015), &cfg);
    }
    assert_eq!(
        est2.stats.impulse_samples, 1,
        "probe clearing both disloc and zscore gates must register and settle"
    );
}

#[test]
fn m3_settled_probe_writes_well_formed_event_csv_row() {
    let mut cfg = base_cfg();
    cfg.grid_ms = 200;
    cfg.stats_window_sec = 60.0;
    cfg.min_grid_samples = 20;
    cfg.min_basis_samples = 5;
    cfg.empirical_horizon_sec = 2.0;
    cfg.min_impulse_samples = 1;
    cfg.signal_persist_sec = 0.10;
    cfg.entropy_order_latency_ms = 150.0;
    cfg.latency_slip_buffer_bps = 1.0;
    cfg.min_impulse_bps = 5.0;
    cfg.min_disloc_bps = 4.0;
    cfg.min_impulse_zscore = 1.5;

    let mut est = LeadLagEstimator::new();
    est.set_fee_bps(0.9, 0.0);
    let t0 = 1_700_000_000.0;
    let mk = |t: f64, age: f64, px: f64| {
        BookSample::new(t + age, Some(t), px * 0.99995, 50.0, px * 1.00005, 50.0)
    };
    for k in 0..80 {
        let t = t0 + k as f64 * 0.25;
        let px = 100.0 + (k % 2) as f64 * 0.001;
        est.on_book(VenueId::Hedge, mk(t, 0.003, px), &cfg);
        est.on_book(VenueId::Entropy, mk(t, 0.300, px), &cfg);
    }
    est.refresh(&cfg, t0 + 21.0);
    est.stats.leader = Some(VenueId::Hedge);

    let dir = tmp_dir();
    let csv_path = dir.join("ll-events-ABC.csv");

    // Probe 1: follower moves +4 bps by t0+0.25s (before exec_latency=253ms), then +12 bps at t0+0.35s (tau=350ms).
    let t_imp = t0 + 22.0;
    let mut settled = Vec::new();
    settled.extend(est.on_book(VenueId::Hedge, mk(t_imp, 0.003, 100.12), &cfg));
    settled.extend(est.on_book(VenueId::Entropy, mk(t_imp, 0.300, 100.00), &cfg));
    settled.extend(est.on_book(VenueId::Entropy, mk(t_imp + 0.25, 0.300, 100.04), &cfg));
    settled.extend(est.on_book(VenueId::Entropy, mk(t_imp + 0.35, 0.300, 100.12), &cfg));
    for step in 2..=10 {
        let t = t_imp + step as f64 * 0.25;
        settled.extend(est.on_book(VenueId::Hedge, mk(t, 0.003, 100.12), &cfg));
        settled.extend(est.on_book(VenueId::Entropy, mk(t, 0.300, 100.12), &cfg));
    }
    assert_eq!(settled.len(), 1, "expected exactly 1 settled probe");
    state::append_event(&csv_path, &settled[0]);

    // Probe 2: follower never catches up -> tau_ms must be empty, hit = 0.
    // Stop at t_imp2 + 2.0s (step == 8) so only the probe registered at t_imp2 settles.
    let t_imp2 = t_imp + 4.0;
    let mut settled2 = Vec::new();
    settled2.extend(est.on_book(VenueId::Hedge, mk(t_imp2, 0.003, 100.24), &cfg));
    settled2.extend(est.on_book(VenueId::Entropy, mk(t_imp2, 0.300, 100.12), &cfg));
    for step in 1..=8 {
        let t = t_imp2 + step as f64 * 0.25;
        settled2.extend(est.on_book(VenueId::Hedge, mk(t, 0.003, 100.24), &cfg));
        settled2.extend(est.on_book(VenueId::Entropy, mk(t, 0.300, 100.12), &cfg));
    }
    assert_eq!(settled2.len(), 1, "expected second settled probe");
    state::append_event(&csv_path, &settled2[0]);

    let text = std::fs::read_to_string(&csv_path).expect("ll-events csv");
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 3, "header + 2 rows; got:\n{text}");
    assert_eq!(
        lines[0],
        "t0_ex,leader,dir,impulse_bps,zscore,disloc_bps,follower_spread_bps,cost_bps,exec_latency_ms,tau_ms,raw_at_entry_bps,post_lat_bps,beta,hit"
    );
    assert_eq!(lines[0], EVENT_HEADER);

    let c1: Vec<&str> = lines[1].split(',').collect();
    assert_eq!(c1.len(), 14, "row1: {c1:?}");
    let f1 = |i: usize| c1[i].parse::<f64>().expect("float");
    assert!((f1(0) - t_imp).abs() < 1e-3);
    assert_eq!(c1[1], "hedge");
    assert_eq!(c1[2], "1");
    assert!((f1(3) - 12.0).abs() < 0.2, "impulse_bps {}", c1[3]);
    assert!(f1(4) >= 1.5, "zscore {}", c1[4]);
    assert!((f1(5) - 12.0).abs() < 0.2, "disloc_bps {}", c1[5]);
    assert!((f1(6) - 1.0).abs() < 0.05, "follower_spread_bps {}", c1[6]);
    // cost = 1.0 spread + 1.0 latency_slip_buffer + 2 * 0.9 fee = 3.8 bps
    assert!((f1(7) - 3.8).abs() < 0.05, "cost_bps {}", c1[7]);
    assert!((f1(8) - 253.0).abs() < 1.0, "exec_latency_ms {}", c1[8]);
    assert!((f1(9) - 350.0).abs() < 1.0, "tau_ms {}", c1[9]);
    assert!((f1(10) - 4.0).abs() < 0.1, "raw_at_entry_bps {}", c1[10]);
    assert!((f1(11) - 8.0).abs() < 0.1, "post_lat_bps {}", c1[11]);
    assert!((f1(12) - (8.0 / 12.0)).abs() < 0.03, "beta {}", c1[12]);
    assert_eq!(c1[13], "1", "post_lat 8 bps > cost 3.8 bps must be hit=1");

    let c2: Vec<&str> = lines[2].split(',').collect();
    assert_eq!(c2.len(), 14, "row2: {c2:?}");
    assert_eq!(c2[9], "", "tau_ms must be empty when follower never caught up");
    assert_eq!(c2[13], "0", "no follow-through must be hit=0");

    let _ = std::fs::remove_dir_all(&dir);
}
