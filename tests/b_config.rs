//! [B] Parity tests for: config, limits, sizing.
//!
//! Ports (tests.md §2.2-§2.4): test_config.py :39 :52 :61 :76 :83 :91 :96 :100 :113 :134 :139;
//! test_engine.py :625 (single-leg validation); test_hard_limits.py :31 :37 :45 :52 :58 and the
//! enforce part of :63 (the `_update_caps` half is owner F's); test_sizing.py :14 :27 :39.
//! Plus: the PyYAML 1.1 cases of config.md §2.3, CC-1, validator message texts, the TKN deploy files
//! (config.md §0: 0 clamps, hard_cap_usd 3700, weights 0.833 / 20 / 20) and the main.py `[LIMITS]` lines.

use entropy_arb_rs::config::{
    self, inject_read_identity, load_config, parse_yaml_py, risk_conf, single_leg_conf, validate, ConfVenueKind,
    EnvSource, LoadError, YamlNode,
};
use entropy_arb_rs::limits::{self, HardLimitError, LimitsError};
use entropy_arb_rs::sizing::{self, Weights, CLAIM_TTL_SEC};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

// ------------------------------------------------------------------------------------------------
// helpers
// ------------------------------------------------------------------------------------------------

static SEQ: AtomicUsize = AtomicUsize::new(0);

fn tmp_dir() -> PathBuf {
    let n = SEQ.fetch_add(1, Ordering::SeqCst);
    let d = std::env::temp_dir().join(format!("b_config-{}-{}", std::process::id(), n));
    std::fs::create_dir_all(&d).expect("mkdir tmp");
    d
}

fn write_tmp(text: &str) -> PathBuf {
    let p = tmp_dir().join("cfg.yaml");
    std::fs::write(&p, text).expect("write tmp");
    p
}

fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).to_path_buf()
}

const MINIMAL: &str = "\nthresholds:\n  midline_bps: 5.0\n  upper_bps: 4.0\n  lower_bps: 3.0\n";

fn load(yaml: &str, symbol: &str, hedge: &str) -> Result<config::Config, LoadError> {
    load_config(&write_tmp(yaml), &EnvSource::None, symbol, hedge)
}

fn load_ok(yaml: &str) -> config::Config {
    load(yaml, "ABC", "lighter-rh").expect("config loads")
}

/// `expect_error` of test_config.py: a ConfigError whose text contains `needle`.
fn expect_error(yaml: &str, needle: &str, symbol: &str, hedge: &str) -> String {
    match load(yaml, symbol, hedge) {
        Err(LoadError::Config(e)) => {
            assert!(e.0.contains(needle), "{needle:?} not in {:?}", e.0);
            e.0
        }
        Err(LoadError::Other(e)) => panic!("expected ConfigError containing {needle:?}, got Other({e})"),
        Ok(_) => panic!("expected ConfigError containing {needle:?}"),
    }
}

fn config_err(yaml: &str) -> String {
    match load(yaml, "ABC", "lighter-rh") {
        Err(LoadError::Config(e)) => e.0,
        Err(LoadError::Other(e)) => panic!("expected ConfigError, got Other({e})"),
        Ok(_) => panic!("expected ConfigError"),
    }
}

fn y(text: &str) -> YamlNode {
    parse_yaml_py(text).expect("yaml parses")
}

fn approx(a: f64, b: f64) {
    assert!((a - b).abs() <= 1e-9, "{a} != {b}");
}

// ------------------------------------------------------------------------------------------------
// test_config.py
// ------------------------------------------------------------------------------------------------

#[test]
fn test_example_config_loads() {
    let cfg = load_config(&repo().join("config.example.yaml"), &EnvSource::None, "ABC", "lighter-rh").expect("example");
    assert_eq!(cfg.symbol, "ABC");
    assert!(cfg.entropy.kind == ConfVenueKind::Hl && cfg.entropy.hl_dex == "io");
    assert_eq!(cfg.hedge_venue, "lighter-rh");
    assert_eq!(cfg.hedge.kind, ConfVenueKind::Lighter);
    assert_eq!(cfg.hedge.lighter_profile.as_ref().map(|p| p.chain_id), Some(466324));
    assert!(cfg.entropy.symbol == "ABC" && cfg.hedge.symbol == "ABC");
    assert!(cfg.recorder_enabled && !cfg.recorder_csv.is_empty());
    assert!(!cfg.dashboard && !cfg.log_file.is_empty());
}

#[test]
fn test_lead_lag_example_config_loads() {
    let cfg = load_config(
        &repo().join("config-lead-lag.example.yaml"),
        &EnvSource::None,
        "ABC",
        "lighter",
    )
    .expect("lead-lag example");
    assert!(cfg.lead_lag.enabled);
    assert_eq!(cfg.leverage, 5);
    assert_eq!(cfg.lead_lag.min_follow_beta, 0.10);
    assert_eq!(cfg.lead_lag.min_hit_rate, 0.15);
    assert_eq!(cfg.lead_lag.min_net_edge_bps, 1.0);
    assert_eq!(cfg.lead_lag.max_position_usd, 250.0);
    assert_eq!(cfg.lead_lag.max_order_notional_usd, 150.0);
    assert_eq!(cfg.lead_lag.entropy_order_latency_ms, 150.0);
    assert_eq!(cfg.lead_lag.hedge_order_latency_ms, 305.0);
    assert_eq!(cfg.lead_lag.entropy_feed_age_prior_ms, 225.0);
    assert_eq!(cfg.lead_lag.hedge_feed_age_prior_ms, 5.0);
    assert_eq!(cfg.lead_lag.min_feed_age_samples, 50);
    assert_eq!(cfg.fee_guard, config::FeeGuardMode::Auto);
}

#[test]
fn test_minimal_defaults() {
    let cfg = load(MINIMAL, "ABC", "lighter").expect("loads");
    assert!(cfg.midline_bps == 5.0 && cfg.upper_bps == 4.0 && cfg.lower_bps == 3.0);
    assert_eq!(cfg.hedge.label, "LIGHTER");
    assert_eq!(cfg.hedge.lighter_profile.as_ref().map(|p| p.chain_id), Some(304));
    assert_eq!(cfg.take_fraction, 0.5);
    assert!(cfg.recorder_enabled);
    // tests.md Q13: defaults that bite
    assert_eq!(cfg.no_open_windows_et, "09:15-09:45,15:45-16:15");
    assert!(cfg.batch_legs);
    assert_eq!(cfg.hedge_leg_slippage_bps, -1.0);
    assert_eq!(cfg.midline_buy_bps, -5.0);
    assert_eq!(cfg.max_order_notional, 500.0);
    assert_eq!(cfg.min_order_notional, 10.0);
    assert_eq!(cfg.entropy.fee_bps, 0.9);
    assert_eq!(cfg.entropy.orders_per_min, 120);
    assert_eq!(cfg.hedge.fee_bps, 0.0);
    assert_eq!(cfg.hedge.orders_per_min, 30);
    assert_eq!(cfg.hedge.cap_usd, 1000.0);
    assert_eq!(cfg.reconcile_sec, 15.0);
    assert_eq!(cfg.max_one_leg_events, 3);
    assert_eq!(cfg.chase_giveback_bps, 1.0);
    assert_eq!(cfg.midline_refresh_min, 15.0);
    assert_eq!(cfg.recorder_csv, "logs/minutes.csv");
    assert_eq!(cfg.trades_csv, "logs/trades.csv");
    assert_eq!(cfg.log_file, "logs/engine.log");
    assert_eq!(cfg.log_level, "INFO");
    assert_eq!(cfg.weights_file, "weights.yaml");
    assert_eq!(cfg.close_bps, None);
    assert_eq!(cfg.hard_cap_usd, 0.0);
    assert_eq!(cfg.hl_api_url, "https://api.hyperliquid.xyz");
    assert_eq!(cfg.hl_ws_url, "wss://api.hyperliquid.xyz/ws");
    assert_eq!(cfg.risk, config::RiskConf::default());
    assert_eq!(cfg.single_leg, config::SingleLegConf::default());
}

#[test]
fn test_tradexyz_hedge_rejected() {
    // Dual-HL (tradexyz hedge) is not ported: share_nonces_with, include_core_equity, shadow identity
    let err = load(MINIMAL, "ABC", "tradexyz");
    match err {
        Err(LoadError::Config(e)) => {
            assert!(e.0.contains("--hedge tradexyz"));
            assert!(e.0.contains("not yet supported"));
            assert!(e.0.contains("share_nonces_with"));
        }
        _ => panic!("Expected config error for tradexyz hedge, got {:?}", err),
    }
}

#[test]
fn test_xyz_primary_dex() {
    // Test xyz as primary dex with lighter hedge (valid)
    let cfg = load(&format!("{MINIMAL}\nentropy:\n  dex: xyz\n"), "ABC", "lighter").expect("loads");
    assert_eq!(cfg.entropy.hl_dex, "xyz");
    assert_eq!(cfg.entropy.kind, ConfVenueKind::Hl);
    assert_eq!(cfg.entropy.label, "XYZ"); // xyz -> XYZ label
    assert_eq!(cfg.hedge.kind, ConfVenueKind::Lighter);
    
    // Test that io is still the default when dex is omitted
    let cfg = load(MINIMAL, "ABC", "lighter").expect("loads");
    assert_eq!(cfg.entropy.hl_dex, "io");
    assert_eq!(cfg.entropy.label, "ENTROPY"); // io -> ENTROPY label (backward compat)
    
    // Test explicit io still works
    let cfg = load(&format!("{MINIMAL}\nentropy:\n  dex: io\n"), "ABC", "lighter").expect("loads");
    assert_eq!(cfg.entropy.hl_dex, "io");
    assert_eq!(cfg.entropy.label, "ENTROPY");
}

#[test]
fn test_dual_hl_rejection() {
    // Dual-HL is rejected regardless of which dexes are used (share_nonces_with not ported)
    // Test io primary + tradexyz hedge (would be different dexes but still dual-HL)
    let err = load(&format!("{MINIMAL}\nentropy:\n  dex: io\n"), "ABC", "tradexyz");
    match err {
        Err(LoadError::Config(e)) => {
            assert!(e.0.contains("--hedge tradexyz"));
            assert!(e.0.contains("not yet supported"));
        }
        _ => panic!("Expected config error for dual-HL, got {:?}", err),
    }
    
    // Test xyz primary + tradexyz hedge (same dex, also dual-HL)
    let err = load(&format!("{MINIMAL}\nentropy:\n  dex: xyz\n"), "ABC", "tradexyz");
    match err {
        Err(LoadError::Config(e)) => {
            assert!(e.0.contains("--hedge tradexyz"));
            assert!(e.0.contains("not yet supported"));
        }
        _ => panic!("Expected config error for dual-HL, got {:?}", err),
    }
}

#[test]
fn test_unknown_key_rejected() {
    let e = expect_error(&format!("{MINIMAL}\nthresholdz:\n  x: 1\n"), "unknown config key 'thresholdz'", "ABC", "lighter-rh");
    assert_eq!(
        e,
        "unknown config key 'thresholdz' (valid: entropy, execution, hedge, inventory, lead_lag, logging, recorder, risk, single_leg, sizing, thresholds)"
    );
    let e = expect_error(&format!("{MINIMAL}\nsizing:\n  take_fractionn: 0.5\n"), "sizing.take_fractionn", "ABC", "lighter-rh");
    assert_eq!(
        e,
        "unknown config key 'sizing.take_fractionn' (valid: dynamic, edge_scale_full_bps, edge_scale_min_frac, \
         max_order_notional_usd, min_order_notional_usd, order_cap_frac, order_margin_frac, take_fraction, weights_file)"
    );
}

#[test]
fn test_markets_no_longer_config_keys() {
    expect_error(&format!("symbol: ABC\n{MINIMAL}"), "unknown config key 'symbol'", "ABC", "lighter-rh");
    expect_error(&format!("hedge_venue: tradexyz\n{MINIMAL}"), "unknown config key 'hedge_venue'", "ABC", "lighter-rh");
}

#[test]
fn test_bad_cli_markets() {
    let e = expect_error(MINIMAL, "--hedge", "ABC", "binance");
    assert_eq!(
        e,
        "--hedge must be one of ['lighter', 'lighter-rh', 'tradexyz', 'variational'], got 'binance' / \
         --hedge 必须是 ['lighter', 'lighter-rh', 'tradexyz', 'variational'] 之一"
    );
    let e = expect_error(MINIMAL, "--symbol", "", "lighter-rh");
    assert_eq!(e, "--symbol is required, e.g. --symbol ABC / 必须用 --symbol 指定交易品种");
    // whitespace-only symbol is stripped to "" as well; a padded one is stripped (not upper-cased)
    expect_error(MINIMAL, "--symbol", "   ", "lighter-rh");
    let cfg = load(MINIMAL, " tkn ", "lighter").expect("loads");
    assert_eq!(cfg.symbol, "tkn");
}

#[test]
fn test_missing_thresholds() {
    let e = expect_error("recorder:\n  enabled: true\n", "thresholds.", "ABC", "lighter-rh");
    assert_eq!(e, "'thresholds.midline_bps' is required \u{2014} derive it from recorded minute data / 必须填写，请用采集的分钟数据计算后填入");
}

#[test]
fn test_nonpositive_band() {
    let e = expect_error("thresholds:\n  midline_bps: 5\n  upper_bps: 0\n  lower_bps: 3\n", "must be > 0", "ABC", "lighter-rh");
    assert_eq!(e, "thresholds.upper_bps and lower_bps must be > 0 (the round trip nets upper+lower bps after fees)");
}

/// test_engine.py:1198 `test_rolling_band_config_validation`, with the exact ConfigError texts.
#[test]
fn test_rolling_band_config_validation() {
    let base = "thresholds:\n  midline_bps: 0\n  upper_bps: 1\n  lower_bps: 1\n";
    for (extra, msg) in [
        ("  band_k: 1.0\n", "'thresholds.band_k' needs midline_window_h > 0 (the rolling midline) / 滚动带宽需要 midline_window_h > 0"),
        ("  band_k: 0\n  midline_window_h: 12\n", "'thresholds.band_k' and 'band_window_h' must be > 0 / 必须大于 0"),
        ("  band_k: 1.0\n  midline_window_h: 12\n  dual_track: true\n", "'thresholds.band_k' cannot be combined with dual_track / 滚动带宽不能与 dual_track 同用"),
        (
            "  band_k: 1.0\n  midline_window_h: 12\n  band_max_bps: 0.5\n",
            "'thresholds.band_max_bps' (0.5) is below the configured band / band_max_bps 不能小于 upper_bps/lower_bps",
        ),
        ("  band_k: 1.0\n  midline_window_h: 12\n  band_window_h: 0\n", "'thresholds.band_k' and 'band_window_h' must be > 0 / 必须大于 0"),
        // the band checks run before the `upper_bps > 0` check (config.py:472-489)
        (
            "  band_k: 1.0\n  midline_window_h: 12\n  band_max_bps: -1\n",
            "'thresholds.band_max_bps' (-1) is below the configured band / band_max_bps 不能小于 upper_bps/lower_bps",
        ),
    ] {
        assert_eq!(config_err(&format!("{base}{extra}")), msg);
    }
    let cfg = load_ok(&format!("{base}  band_k: 1.0\n  midline_window_h: 12\n"));
    assert_eq!((cfg.band_k, cfg.band_window_h, cfg.band_min_bps, cfg.band_max_bps), (Some(1.0), 24.0, None, 40.0));
    // band_k absent: band_window_h / band_max_bps are read but inert
    let cfg = load_ok(&format!("{base}  band_window_h: 6\n  band_max_bps: 0.5\n"));
    assert_eq!((cfg.band_k, cfg.band_window_h, cfg.band_min_bps, cfg.band_max_bps), (None, 6.0, None, 0.5));
    let cfg = load_ok(MINIMAL);
    assert_eq!((cfg.band_k, cfg.band_window_h, cfg.band_min_bps, cfg.band_max_bps), (None, 24.0, None, 40.0));
}

#[test]
fn test_rolling_band_min_bps_config_validation() {
    // band_min_bps without band_k is rejected (not silently ignored)
    assert_eq!(
        config_err("thresholds:\n  midline_bps: 0\n  upper_bps: 20\n  lower_bps: 20\n  band_min_bps: 6\n"),
        "'thresholds.band_min_bps' requires thresholds.band_k / band_min_bps 需要启用 band_k"
    );
    let base = "thresholds:\n  midline_bps: 0\n  upper_bps: 20\n  lower_bps: 20\n  midline_window_h: 12\n  band_k: 1.5\n";
    for (extra, msg) in [
        ("  band_min_bps: 0\n", "'thresholds.band_min_bps' must be > 0 / 必须大于 0"),
        ("  band_min_bps: -2\n", "'thresholds.band_min_bps' must be > 0 / 必须大于 0"),
        (
            "  band_min_bps: 15\n  band_max_bps: 10\n",
            "'thresholds.band_max_bps' (10) is below band_min_bps (15) / band_max_bps 不能小于 band_min_bps",
        ),
    ] {
        assert_eq!(config_err(&format!("{base}{extra}")), msg);
    }
    // band_min_bps < configured upper/lower is valid (allows narrowing)
    let cfg = load_ok(&format!("{base}  band_min_bps: 6\n  band_max_bps: 30\n"));
    assert_eq!((cfg.band_min_bps, cfg.band_max_bps), (Some(6.0), 30.0));
    // band_min_bps == band_max_bps is valid; cold-start upper/lower > band_max_bps is allowed when band_min_bps is set
    let cfg = load_ok(&format!("{base}  band_min_bps: 6\n  band_max_bps: 15\n"));
    assert_eq!((cfg.band_min_bps, cfg.band_max_bps), (Some(6.0), 15.0));
    let cfg = load_ok(&format!("{base}  band_min_bps: 10\n  band_max_bps: 10\n"));
    assert_eq!((cfg.band_min_bps, cfg.band_max_bps), (Some(10.0), 10.0));
}

#[test]
fn test_entropy_ws_url_config_and_validation() {
    let cfg = load_ok(MINIMAL);
    assert_eq!(cfg.hl_ws_url, "wss://api.hyperliquid.xyz/ws");
    let cfg = load_ok(&format!("{MINIMAL}\nentropy:\n  ws_url: ws://127.0.0.1:8787\n"));
    assert_eq!(cfg.hl_ws_url, "ws://127.0.0.1:8787");
    let e = config_err(&format!("{MINIMAL}\nentropy:\n  ws_url: https://api.hyperliquid.xyz/ws\n"));
    assert_eq!(e, "'entropy.ws_url' must start with ws:// or wss://, got 'https://api.hyperliquid.xyz/ws'");
}

/// config.py:497-498: take_profit_margin_bps defaults to 1.0 and must be >= 0, checked only with take_profit_bps.
#[test]
fn test_take_profit_margin_config() {
    let base = "thresholds:\n  midline_bps: 0\n  upper_bps: 20\n  lower_bps: 20\n  no_loss_exit: true\n";
    assert_eq!(
        config_err(&format!("{base}  take_profit_bps: 10\n  take_profit_margin_bps: -0.5\n")),
        "thresholds.take_profit_margin_bps must be >= 0"
    );
    let cfg = load_ok(&format!("{base}  take_profit_bps: 10\n"));
    assert_eq!((cfg.take_profit_bps, cfg.take_profit_margin_bps), (10.0, 1.0));
    let cfg = load_ok(&format!("{base}  take_profit_bps: 10\n  take_profit_margin_bps: 0\n"));
    assert_eq!(cfg.take_profit_margin_bps, 0.0);
    // take-profit off: the margin is read but not checked
    let cfg = load_ok(&format!("{base}  take_profit_margin_bps: -0.5\n"));
    assert_eq!(cfg.take_profit_margin_bps, -0.5);
    assert_eq!(load_ok(MINIMAL).take_profit_margin_bps, 1.0);
}


/// test_config.py:113 plus the LIVE `.env` overlay. All process-env mutation of this test binary lives in
/// this one test (tests run on parallel threads).
#[test]
fn test_lighter_key_per_symbol_and_dotenv() {
    std::env::set_var("LIGHTER_ACCOUNT_INDEX", "123");
    std::env::set_var("LIGHTER_API_KEY_INDEX", "2");
    std::env::set_var("LIGHTER_API_PRIVATE_KEY", "shared");
    std::env::set_var("LIGHTER_KEY_DEF", "5:0xabc");
    let c = config::lighter_creds_from_env("DEF").expect("def");
    assert_eq!((c.account_index, c.api_key_index, c.api_private_key.as_deref()), (Some(123), Some(5), Some("0xabc")));
    let c = config::lighter_creds_from_env("ABC").expect("abc");
    assert_eq!((c.api_key_index, c.api_private_key.as_deref()), (Some(2), Some("shared")));
    std::env::set_var("LIGHTER_KEY_MNO", "notanumber:0xabc");
    assert!(matches!(config::lighter_creds_from_env("MNO"), Err(LoadError::Config(e))
        if e.0 == "LIGHTER_KEY_MNO must be '<api_key_index>:<api_private_key>'"));
    // key never in the Debug output (Python repr=False)
    let c = config::lighter_creds_from_env("DEF").expect("def");
    assert!(!format!("{c:?}").contains("0xabc"));
    // lower-case symbol -> upper-cased variable name; keys containing ':' keep the rest
    std::env::set_var("LIGHTER_KEY_ABC", " 7 : k:ey ");
    let c = config::lighter_creds_from_env("abc").expect("abc");
    assert_eq!((c.api_key_index, c.api_private_key.as_deref()), (Some(7), Some("k:ey")));
    // _env_s / _env_i
    std::env::set_var("B_CFG_WS", "   ");
    assert_eq!(config::env_s("B_CFG_WS").as_deref(), Some("")); // PY-QUIRK: whitespace-only -> ""
    std::env::set_var("B_CFG_EMPTY", "");
    assert_eq!(config::env_s("B_CFG_EMPTY"), None);
    std::env::set_var("B_CFG_INT", " 1_0 ");
    assert_eq!(config::env_i("B_CFG_INT").expect("int"), Some(10));
    std::env::set_var("B_CFG_INT", "1.0");
    assert!(matches!(config::env_i("B_CFG_INT"), Err(LoadError::Other(_))));

    // LIVE .env overlay (override=True) and creds
    let d = tmp_dir();
    let env_file = d.join(".env");
    std::fs::write(
        &env_file,
        "HL_PRIVATE_KEY=0xpriv\nexport HL_ACCOUNT_ADDRESS=\"0xaddr\"\n# comment\nLIGHTER_KEY_TKN=3:lkey\nLIGHTER_ACCOUNT_INDEX=77\n",
    )
    .expect("write env");
    let cfg_path = write_tmp(MINIMAL);
    let cfg = load_config(&cfg_path, &EnvSource::DotEnv { path: env_file }, "TKN", "lighter").expect("live load");
    let hl = cfg.entropy.hl_creds.clone().expect("hl creds");
    assert_eq!(hl.private_key.as_deref(), Some("0xpriv"));
    assert_eq!(hl.account_address.as_deref(), Some("0xaddr"));
    let lc = cfg.hedge.lighter_creds.clone().expect("lighter creds");
    assert_eq!((lc.account_index, lc.api_key_index, lc.api_private_key.as_deref()), (Some(77), Some(3), Some("lkey")));
    assert!(cfg.creds_complete());
    assert!(!format!("{cfg:?}").contains("0xpriv"));
    // a missing .env is silently nothing
    let cfg = load_config(&cfg_path, &EnvSource::DotEnv { path: d.join("nope.env") }, "TKN", "lighter").expect("no env");
    assert!(cfg.creds_complete()); // values from the earlier overlay are still in the process env
    // SHADOW never reads the env: no creds at all even though the process env has them
    let cfg = load_config(&cfg_path, &EnvSource::None, "TKN", "lighter").expect("shadow load");
    assert!(!cfg.creds_complete());
    assert_eq!(cfg.entropy.hl_creds.as_ref().and_then(|c| c.private_key.clone()), None);
    assert_eq!(cfg.hedge.lighter_creds.as_ref().and_then(|c| c.account_index), None);
}

const MIN_THR: &str = "thresholds:\n  midline_bps: 0\n  upper_bps: 3\n  lower_bps: 3\n";

#[test]
fn test_risk_section_absent_is_disabled() {
    let cfg = load_ok(MIN_THR);
    assert!(!cfg.risk.enabled && !cfg.risk.auto_topup);
}

#[test]
fn test_risk_section_parses_and_validates_order() {
    let cfg = load_ok(&format!("{MIN_THR}risk: {{enabled: true, min_open_distance: 0.07, auto_topup: true}}\n"));
    assert!(cfg.risk.enabled && cfg.risk.auto_topup && cfg.risk.min_open_distance == 0.07);
    let e = config_err(&format!("{MIN_THR}risk: {{min_open_distance: 0.05, topup_distance: 0.06}}\n"));
    assert_eq!(e, "risk: need 0 < hard_distance < topup_distance < min_open_distance < 1");
    let e = config_err(&format!("{MIN_THR}risk: {{no_such_key: 1}}\n"));
    assert!(e.starts_with("unknown config key 'risk.no_such_key' (valid: auto_reduce, auto_topup, enabled, gate_fail_closed,"));
    let e = config_err(&format!("{MIN_THR}risk: {{topup_target_distance: 0.05}}\n"));
    assert_eq!(e, "risk: topup_target_distance must exceed topup_distance");
    let e = config_err(&format!("{MIN_THR}risk: {{reduce_frac: 0}}\n"));
    assert_eq!(e, "risk.reduce_frac must be in (0, 1]");
    // risk errors come before single_leg errors (keyword evaluation order)
    let e = config_err(&format!("{MIN_THR}single_leg: {{enabled: true, entry_bps: 2, exit_bps: 3}}\nrisk: {{reduce_frac: 2}}\n"));
    assert_eq!(e, "risk.reduce_frac must be in (0, 1]");
}

#[test]
fn test_single_leg_config_validation() {
    let cfg = load_ok("\nthresholds:\n  midline_bps: 5.0\n  upper_bps: 4.0\n  lower_bps: 3.0\nexecution:\n  premium_persist_sec: 0.0\n  no_open_windows_et: \"\"\n");
    assert!(!cfg.single_leg.enabled);
    let e = single_leg_conf(Some(&y("{enabled: true, entry_bps: 2, exit_bps: 3}"))).expect_err("exit >= entry");
    assert_eq!(e.0, "single_leg: need 0 <= exit_bps < entry_bps");
    let e = single_leg_conf(Some(&y("{enabled: true, clip_usd: 500, max_inventory_usd: 300}"))).expect_err("clip");
    assert_eq!(e.0, "single_leg: clip_usd must not exceed max_inventory_usd");
    let e = single_leg_conf(Some(&y("{enabled: true, stop_bps: 0}"))).expect_err("stop");
    assert_eq!(e.0, "single_leg: stop_bps, time_stop_sec, clip_usd must be > 0");
    // disabled: no validation
    assert!(single_leg_conf(Some(&y("{entry_bps: 2, exit_bps: 3}"))).is_ok());
    // risk_conf with no section validates the defaults (always runs)
    assert_eq!(risk_conf(None).expect("defaults"), config::RiskConf::default());
}

// ------------------------------------------------------------------------------------------------
// Validator texts (config.md §2.3) and the PyYAML 1.1 dialect
// ------------------------------------------------------------------------------------------------

#[test]
fn validator_messages() {
    let m = |extra: &str| config_err(&format!("{MIN_THR}{extra}"));
    assert_eq!(m("execution: {leverage: 3.0}\n"), "'execution.leverage' must be an integer, got 3.0");
    assert_eq!(m("execution: {leverage: true}\n"), "'execution.leverage' must be an integer, got True");
    assert_eq!(m("sizing: {take_fraction: null}\n"), "'sizing.take_fraction' must be a number, got None");
    assert_eq!(m("sizing: {take_fraction: '0.5'}\n"), "'sizing.take_fraction' must be a number, got '0.5'");
    assert_eq!(m("sizing: {take_fraction: yes}\n"), "'sizing.take_fraction' must be a number, got True");
    assert_eq!(m("thresholds2: 1\n"), "unknown config key 'thresholds2' (valid: entropy, execution, hedge, inventory, lead_lag, logging, recorder, risk, single_leg, sizing, thresholds)");
    assert_eq!(m("execution: {use_bbo: 'yes'}\n"), "'execution.use_bbo' must be true/false, got 'yes'");
    assert_eq!(m("logging: {level: [1, 2]}\n"), "'logging.level' must be a string, got [1, 2]");
    assert_eq!(m("logging: {level: {a: 1}}\n"), "'logging.level' must be a string, got {'a': 1}");
    assert_eq!(m("risk:\n"), "'risk' must be a mapping");
    // PY-QUIRK config.md §8.9: close_bps: null is rejected by the validator
    assert_eq!(m("thresholds: {midline_bps: 0, upper_bps: 3, lower_bps: 3, close_bps: null}\n"), "'thresholds.close_bps' must be a number, got None");
    // non-string key: str(key)
    assert!(m("1: 2\n").starts_with("unknown config key '1' (valid: "));
    assert!(m("execution: {yes: 1}\n").starts_with("unknown config key 'execution.True' (valid: "));
    // root not a mapping
    assert_eq!(config_err("[1, 2]\n"), "'<root>' must be a mapping");
    // leverage / take_fraction / dex rules
    assert_eq!(m("execution: {leverage: 11}\n"), "execution.leverage must be 1..10 \u{2014} both legs are isolated; the hedge does not stop a liquidation");
    assert_eq!(
        m("sizing: {take_fraction: 0}\n"),
        "sizing.take_fraction must be in (0, 1] \u{2014} taking more than the profitable depth loses money on the tail / 必须在 (0, 1] 之间"
    );
    // xyz is now valid for entropy.dex
    let cfg = load_ok(&format!("{MIN_THR}entropy: {{dex: xyz}}\n"));
    assert_eq!(cfg.entropy.hl_dex, "xyz");
    // but invalid dex values are still rejected
    assert_eq!(
        m("entropy: {dex: invalid}\n"),
        "entropy.dex must be 'io' or 'xyz' \u{2014} only EntropyIO and Trade.xyz are supported as primary Hyperliquid dexes"
    );
    // ints accepted for float keys; NaN passes the band check (PY-QUIRK §8.10)
    let cfg = load_ok("thresholds: {midline_bps: 0, upper_bps: .nan, lower_bps: 3}\n");
    assert!(cfg.upper_bps.is_nan());
    // midline 0 -> midline_buy_bps is -0.0 (PY-QUIRK §8.11)
    let cfg = load_ok(MIN_THR);
    assert!(cfg.midline_buy_bps == 0.0 && cfg.midline_buy_bps.is_sign_negative());
    // empty file -> {} -> thresholds missing; falsy root (0) also -> {}
    assert!(config_err("").starts_with("'thresholds.midline_bps' is required"));
    assert!(config_err("0\n").starts_with("'thresholds.midline_bps' is required"));
    // missing file
    match load_config(Path::new("/nonexistent/b-config.yaml"), &EnvSource::None, "TKN", "lighter") {
        Err(LoadError::Config(e)) => assert_eq!(
            e.0,
            "config file '/nonexistent/b-config.yaml' not found \u{2014} copy config.example.yaml to config.yaml and edit it / \
             未找到配置文件，请先复制 config.example.yaml 为 config.yaml 并修改"
        ),
        other => panic!("unexpected {other:?}"),
    }
    // YAML syntax error -> Other (traceback, exit 1)
    assert!(matches!(load("thresholds: {a: [\n", "TKN", "lighter"), Err(LoadError::Other(_))));
    // validate() directly
    assert!(validate(&y(MIN_THR)).is_ok());
}

#[test]
fn yaml_11_resolution() {
    let v = |s: &str| y(&format!("k: {s}\n")).get("k").cloned().expect("k");
    assert_eq!(v("15:45"), YamlNode::Int(945)); // sexagesimal
    assert_eq!(v("09:15"), YamlNode::Str("09:15".into()));
    assert_eq!(v("1e3"), YamlNode::Str("1e3".into())); // PyYAML floats need a dot
    assert_eq!(v("1.0e3"), YamlNode::Str("1.0e3".into())); // ... and a signed exponent
    assert_eq!(v("1.0e+3"), YamlNode::Float(1000.0));
    for t in ["yes", "Yes", "YES", "on", "On", "true", "True", "TRUE"] {
        assert_eq!(v(t), YamlNode::Bool(true), "{t}");
    }
    for t in ["no", "No", "off", "OFF", "false", "False"] {
        assert_eq!(v(t), YamlNode::Bool(false), "{t}");
    }
    assert_eq!(v("yEs"), YamlNode::Str("yEs".into()));
    assert_eq!(v("017"), YamlNode::Int(15)); // octal
    assert_eq!(v("0o17"), YamlNode::Str("0o17".into()));
    assert_eq!(v("08"), YamlNode::Str("08".into()));
    assert_eq!(v("1_000"), YamlNode::Int(1000));
    assert_eq!(v("0x1F"), YamlNode::Int(31));
    assert_eq!(v("0b101"), YamlNode::Int(5));
    assert_eq!(v("-12"), YamlNode::Int(-12));
    assert_eq!(v("+12"), YamlNode::Int(12));
    assert_eq!(v("190:20:30"), YamlNode::Int(685230));
    assert_eq!(v("190:20:30.15"), YamlNode::Float(685230.15));
    assert_eq!(v("20"), YamlNode::Int(20));
    assert_eq!(v("0.833"), YamlNode::Float(0.833));
    assert_eq!(v("1."), YamlNode::Float(1.0));
    assert_eq!(v(".5"), YamlNode::Float(0.5));
    assert_eq!(v("-.inf"), YamlNode::Float(f64::NEG_INFINITY));
    assert!(matches!(v(".NaN"), YamlNode::Float(f) if f.is_nan()));
    assert_eq!(v("~"), YamlNode::Null);
    assert_eq!(v("null"), YamlNode::Null);
    assert_eq!(v(""), YamlNode::Null);
    assert_eq!(v("\"yes\""), YamlNode::Str("yes".into()));
    assert_eq!(v("'12'"), YamlNode::Str("12".into()));
    assert_eq!(v("!!str 12"), YamlNode::Str("12".into()));
    assert_eq!(v("!!float 1"), YamlNode::Float(1.0));
    assert_eq!(v("io"), YamlNode::Str("io".into()));
    assert_eq!(v("\"\""), YamlNode::Str(String::new()));
    let neg0 = v("-0.0");
    assert!(matches!(neg0, YamlNode::Float(f) if f == 0.0 && f.is_sign_negative()));
    // duplicate keys: last wins, first position kept
    let d = y("a: 1\nb: 2\na: 3\n");
    assert_eq!(d, YamlNode::Map(vec![(YamlNode::Str("a".into()), YamlNode::Int(3)), (YamlNode::Str("b".into()), YamlNode::Int(2))]));
    // empty document -> None
    assert_eq!(y(""), YamlNode::Null);
    assert_eq!(y("# only a comment\n"), YamlNode::Null);
    // anchors + merge keys
    let d = y("base: &b {x: 1, y: 2}\nder:\n  <<: *b\n  y: 3\n");
    assert_eq!(d.get("der").and_then(|n| n.get("x")), Some(&YamlNode::Int(1)));
    assert_eq!(d.get("der").and_then(|n| n.get("y")), Some(&YamlNode::Int(3)));
    // PyYAML rejects non-printable characters (ReaderError)
    assert!(parse_yaml_py("k: a\u{1}b\n").is_err());
    assert_eq!(parse_yaml_py("\u{feff}k: 1\n").expect("bom").get("k"), Some(&YamlNode::Int(1)));
    // two documents -> error (ComposerError)
    assert!(parse_yaml_py("a: 1\n---\nb: 2\n").is_err());
    // repr texts
    assert_eq!(y("[1, 2.5, 'x', null, true]").py_repr(), "[1, 2.5, 'x', None, True]");
    // flow mappings of the deploy file
    let d = y("thresholds: {midline_bps: 0.0, upper_bps: 20.0, midline_window_h: 24, dual_track: false}\n");
    assert_eq!(d.get("thresholds").and_then(|t| t.get("midline_window_h")), Some(&YamlNode::Int(24)));
}

#[test]
fn shadow_identity_injection() {
    let mut cfg = load(MINIMAL, "TKN", "lighter").expect("loads");
    inject_read_identity(&mut cfg, "0xAbC", 4242);
    let hl = cfg.entropy.hl_creds.clone().expect("hl");
    assert_eq!((hl.private_key, hl.account_address.as_deref()), (None, Some("0xAbC")));
    let lc = cfg.hedge.lighter_creds.clone().expect("lighter");
    assert_eq!((lc.account_index, lc.api_key_index, lc.api_private_key), (Some(4242), None, None));
    assert!(!cfg.creds_complete()); // read-only identity, no keys
}

// ------------------------------------------------------------------------------------------------
// TKN deploy files (config.md §0)
// ------------------------------------------------------------------------------------------------

#[test]
fn tkn_deploy_files_load_to_the_effective_config() {
    let d = repo().join("tests/fixtures/example");
    let mut cfg = load_config(&d.join("config-TKN.yaml"), &EnvSource::None, "TKN", "lighter").expect("TKN config");
    assert_eq!((cfg.symbol.as_str(), cfg.hedge_venue.as_str()), ("TKN", "lighter"));
    let e = &cfg.entropy;
    assert_eq!((e.key.as_str(), e.kind, e.label.as_str(), e.symbol.as_str()), ("entropy", ConfVenueKind::Hl, "ENTROPY", "TKN"));
    assert_eq!((e.fee_bps, e.cap_usd, e.orders_per_min, e.hl_dex.as_str()), (0.1, 1000.0, 60, "io"));
    let h = &cfg.hedge;
    assert_eq!((h.key.as_str(), h.kind, h.label.as_str(), h.symbol.as_str()), ("hedge", ConfVenueKind::Lighter, "LIGHTER", "TKN"));
    assert_eq!((h.fee_bps, h.cap_usd, h.orders_per_min), (0.0, 1000.0, 10));
    let p = h.lighter_profile.clone().expect("profile");
    assert_eq!(
        (p.name.as_str(), p.api_url.as_str(), p.ws_url.as_str(), p.chain_id),
        ("mainnet", "https://mainnet.zklighter.elliot.ai", "wss://mainnet.zklighter.elliot.ai/stream", 304)
    );
    assert_eq!((cfg.midline_bps, cfg.upper_bps, cfg.lower_bps), (0.0, 30.0, 30.0));
    assert_eq!((cfg.midline_window_h, cfg.midline_refresh_min, cfg.dual_track), (24.0, 5.0, false));
    assert!(cfg.midline_sell_bps == 0.0 && cfg.midline_buy_bps == 0.0 && cfg.midline_buy_bps.is_sign_negative());
    assert_eq!(cfg.close_bps, None);
    assert_eq!((cfg.no_loss_exit, cfg.exit_min_edge_bps, cfg.take_profit_bps), (true, 1.0, 20.0));
    assert_eq!(cfg.take_fraction, 0.5);
    assert_eq!((cfg.max_order_notional, cfg.min_order_notional), (50.0, 11.0));
    assert_eq!((cfg.order_margin_frac, cfg.order_cap_frac), (0.25, 0.2));
    assert_eq!((cfg.edge_scale_full_bps, cfg.edge_scale_min_frac), (0.0, 0.3));
    assert_eq!((cfg.dynamic_caps, cfg.weights_file.as_str()), (true, "weights.yaml"));
    assert_eq!((cfg.inventory_scale_bps, cfg.inventory_floor_frac), (100.0, 0.5));
    assert_eq!((cfg.oneleg_wait_sec, cfg.oneleg_retry_sec, cfg.oneleg_open_edge_bps, cfg.oneleg_abort_bps), (10.0, 0.5, 10.0, 10.0));
    assert!(cfg.hedge_open_edge_bound);
    assert_eq!((cfg.chase_attempts, cfg.chase_giveback_bps), (2, 8.0));
    assert_eq!((cfg.premium_persist_sec, cfg.cooldown_sec, cfg.settle_timeout_sec), (0.3, 1.0, 5.0));
    assert_eq!((cfg.leg_slippage_bps, cfg.hedge_leg_slippage_bps, cfg.hedge_slippage_bps), (2.0, 8.0, 10.0));
    assert_eq!((cfg.net_tolerance_base, cfg.max_consecutive_errors, cfg.leverage, cfg.max_one_leg_events), (0.001, 3, 3, 15));
    assert_eq!((cfg.hedge_quiet_sec, cfg.chase_attempts, cfg.chase_giveback_bps, cfg.batch_legs), (0.3, 2, 8.0, false));
    assert_eq!((cfg.no_open_windows_et.as_str(), cfg.no_trade_windows_et.as_str()), ("", ""));
    assert_eq!((cfg.io_momentum_sec, cfg.io_momentum_bps, cfg.use_bbo), (2.0, 1.0, true));
    assert_eq!((cfg.reconcile_sec, cfg.halt_resume_sec, cfg.entropy_first), (30.0, 1800.0, true));
    assert_eq!((cfg.rate_limit_pause_sec, cfg.staleness_sec, cfg.venue_probe_sec, cfg.http_keepalive_sec), (10.0, 10.0, 30.0, 10.0));
    assert_eq!((cfg.midline_refresh_sec, cfg.midline_window_hours, cfg.midline_min_change_bps, cfg.midline_alert_bps), (0.0, 6.0, 1.0, 5.0));
    assert_eq!(cfg.net_trade_tolerance_usd, 0.0);
    assert_eq!((cfg.recorder_enabled, cfg.recorder_csv.as_str()), (true, "logs/minutes-L-TKN.csv"));
    assert_eq!(
        (cfg.log_level.as_str(), cfg.status_interval_sec, cfg.trades_csv.as_str(), cfg.dashboard, cfg.log_file.as_str()),
        ("INFO", 30.0, "logs/trades-TKN.csv", false, "logs/engine-TKN.log")
    );
    let r = &cfg.risk;
    assert_eq!((r.enabled, r.min_open_distance, r.reserve_usd, r.hedge_reserve_usd), (true, 0.10, 20.0, 20.0));
    assert_eq!((r.topup_distance, r.topup_target_distance, r.hard_distance), (0.08, 0.12, 0.03));
    assert_eq!((r.auto_topup, r.auto_reduce, r.reduce_frac), (true, false, 0.5));
    assert_eq!((r.topup_cooldown_sec, r.reduce_block_sec, r.stale_sec, r.gate_fail_closed), (300.0, 600.0, 120.0, true));
    assert!(!cfg.single_leg.enabled);
    assert_eq!(cfg.hard_cap_usd, 0.0);

    // hard limits: nothing clamped
    let lim = limits::load(&d.join("hard_limits.yaml").to_string_lossy()).expect("limits");
    let changes = limits::enforce(&mut cfg, "TKN", &lim).expect("enforce");
    assert!(changes.is_empty(), "{changes:?}");
    assert_eq!(cfg.hard_cap_usd, 1500.0);
    assert!(cfg.dynamic_caps);
    assert_eq!((cfg.entropy.cap_usd, cfg.hedge.cap_usd, cfg.leverage, cfg.max_order_notional), (1000.0, 1000.0, 3, 50.0));

    // weights
    let w = sizing::load_weights(&d.join("weights.yaml")).expect("no raise").expect("weights");
    assert_eq!(w.weights, vec![("TKN".to_string(), 0.5)]);
    assert_eq!((w.buffer_entropy, w.buffer_hedge), (20.0, 20.0));
    // equities 1000/1000 -> dep 980; weight 0.5 x 980 x leverage 3 -> cap 1470
    let dep = sizing::deployable(1000.0, 1000.0, w.buffer_entropy, w.buffer_hedge);
    assert_eq!(dep, 980.0);
    approx(sizing::dynamic_cap(w.get("TKN").unwrap_or(0.0), dep, cfg.leverage as f64), 1470.0);
}

// ------------------------------------------------------------------------------------------------
// test_hard_limits.py
// ------------------------------------------------------------------------------------------------

const LIMITS: &str = "symbols: {TKN: {max_position_usd: 600, max_leverage: 3}}\nmax_order_notional_usd: 300\n\
                      min_exit_edge_bps: 0.5\nmin_open_distance: 0.07\nmin_reserve_usd: 20\n";

#[allow(clippy::too_many_arguments)]
fn cfg_with(cap: f64, lev: i64, order: f64, no_loss: &str, edge: f64, risk: bool, mod_: f64, extra: &str) -> config::Config {
    let text = format!(
        "\nthresholds: {{midline_bps: 0, upper_bps: 20, lower_bps: 20, no_loss_exit: {no_loss}, exit_min_edge_bps: {edge}}}\n\
         entropy: {{dex: io, taker_fee_bps: 0.1, max_position_usd: {cap}}}\n\
         hedge: {{taker_fee_bps: 0.0, max_position_usd: {cap}}}\n\
         sizing: {{max_order_notional_usd: {order}, min_order_notional_usd: 11{extra}}}\n\
         execution: {{leverage: {lev}, no_open_windows_et: \"\", no_trade_windows_et: \"\"}}\n\
         risk: {{enabled: {risk}, min_open_distance: {mod_}, reserve_usd: 20, hedge_reserve_usd: 20}}\n"
    );
    load_config(&write_tmp(&text), &EnvSource::None, "TKN", "lighter").expect("cfg_with")
}

fn cfg_default() -> config::Config {
    cfg_with(399.0, 3, 200.0, "true", 0.5, true, 0.07, "")
}

#[test]
fn test_within_limits_changes_nothing() {
    let mut c = cfg_default();
    assert!(limits::enforce(&mut c, "TKN", &y(LIMITS)).expect("enforce").is_empty());
    assert!(c.entropy.cap_usd == 399.0 && c.leverage == 3 && c.max_order_notional == 200.0);
    assert_eq!(c.hard_cap_usd, 600.0);
}

#[test]
fn test_settings_above_limits_are_clamped_down() {
    let mut c = cfg_with(5000.0, 3, 900.0, "true", 0.5, true, 0.07, "");
    let out = limits::enforce(&mut c, "TKN", &y(LIMITS)).expect("enforce");
    assert!(c.entropy.cap_usd == 600.0 && c.hedge.cap_usd == 600.0);
    assert_eq!(c.max_order_notional, 300.0);
    assert_eq!(
        out,
        vec![
            "ENTROPY max_position_usd 5000 -> 600".to_string(),
            "LIGHTER max_position_usd 5000 -> 600".to_string(),
            "max_order_notional_usd 900 -> 300".to_string(),
        ]
    );
}

#[test]
fn test_no_loss_and_risk_gate_cannot_be_switched_off() {
    let mut c = cfg_with(399.0, 3, 200.0, "false", 0.1, false, 0.08, "");
    let out = limits::enforce(&mut c, "TKN", &y(LIMITS)).expect("enforce");
    assert!(c.no_loss_exit && c.exit_min_edge_bps == 0.5);
    assert!(c.risk.enabled && c.risk.min_open_distance == 0.08); // stricter value kept
    assert_eq!(
        out,
        vec!["no_loss_exit false -> true".to_string(), "exit_min_edge_bps 0.1 -> 0.5".to_string(), "risk.enabled false -> true".to_string()]
    );
}

#[test]
fn test_unlisted_symbol_is_close_only() {
    let mut c = cfg_default();
    let out = limits::enforce(&mut c, "XYZ", &y(LIMITS)).expect("enforce");
    assert!(c.entropy.cap_usd == 0.0 && c.hedge.cap_usd == 0.0 && c.leverage == 1);
    // PY-QUIRK H1: hard_cap_usd 0 = "no ceiling"
    assert_eq!(c.hard_cap_usd, 0.0);
    assert_eq!(
        out,
        vec![
            "ENTROPY max_position_usd 399 -> 0".to_string(),
            "LIGHTER max_position_usd 399 -> 0".to_string(),
            "leverage 3 -> 1".to_string(),
        ]
    );
}

#[test]
fn test_missing_file_refuses_live() {
    let p = tmp_dir().join("nope.yaml");
    let ps = p.to_string_lossy().to_string();
    match limits::load(&ps) {
        Err(LimitsError::Limit(HardLimitError(m))) => {
            assert_eq!(m, format!("hard limits file {ps} missing \u{2014} live trading refused"))
        }
        other => panic!("unexpected {other:?}"),
    }
    // set-but-empty ENTROPY_HARD_LIMITS -> path "" -> missing
    assert_eq!(limits::path(Some("")), "");
    assert_eq!(limits::path(None), "/etc/entropy-arb/hard_limits.yaml");
    assert!(matches!(limits::load(""), Err(LimitsError::Limit(HardLimitError(m))) if m == "hard limits file  missing \u{2014} live trading refused"));
}

#[test]
fn hard_limits_load_shapes() {
    let d = tmp_dir();
    let w = |name: &str, text: &str| -> String {
        let p = d.join(name);
        std::fs::write(&p, text).expect("write");
        p.to_string_lossy().to_string()
    };
    let p = w("nosym.yaml", "max_order_notional_usd: 300\n");
    assert!(matches!(limits::load(&p), Err(LimitsError::Limit(HardLimitError(m))) if m == format!("hard limits file {p}: no 'symbols' section")));
    let p = w("empty.yaml", "");
    assert!(matches!(limits::load(&p), Err(LimitsError::Limit(HardLimitError(m))) if m.ends_with(": no 'symbols' section")));
    // PY-QUIRK §3.2: a non-mapping root is a traceback (Other), not a HardLimitError
    let p = w("list.yaml", "- 1\n");
    assert!(matches!(limits::load(&p), Err(LimitsError::Other(_))));
    let p = w("bad.yaml", "symbols: {TKN: [\n");
    assert!(matches!(limits::load(&p), Err(LimitsError::Limit(HardLimitError(m))) if m.starts_with(&format!("hard limits file {p} unreadable: "))));
    // non-dict symbol entry / null value -> Other (traceback, exit 1)
    let mut c = cfg_default();
    assert!(matches!(limits::enforce(&mut c, "TKN", &y("symbols: {TKN: 3700}\n")), Err(LimitsError::Other(_))));
    assert!(matches!(limits::enforce(&mut c, "TKN", &y("symbols: {TKN: {max_position_usd: null}}\n")), Err(LimitsError::Other(_))));
    // symbol lookup upper-cases the raw CLI string
    let mut c = cfg_default();
    limits::enforce(&mut c, "tkn", &y(LIMITS)).expect("enforce");
    assert_eq!(c.hard_cap_usd, 600.0);
}

#[test]
fn hard_limits_remaining_clamps_and_g_format() {
    let mut c = cfg_with(2_000_000.0, 5, 450.0, "true", 0.5, true, 0.065, ", dynamic: true");
    c.risk.reserve_usd = 5.0;
    c.risk.hedge_reserve_usd = 10.0;
    c.risk.auto_reduce = true;
    let lim = y("symbols: {TKN: {max_position_usd: 1234567, max_leverage: 3}}\nmin_exit_edge_bps: 0.5\nallow_dynamic_caps: false\n");
    let out = limits::enforce(&mut c, "TKN", &lim).expect("enforce");
    assert_eq!(
        out,
        vec![
            "ENTROPY max_position_usd 2e+06 -> 1.23457e+06".to_string(),
            "LIGHTER max_position_usd 2e+06 -> 1.23457e+06".to_string(),
            "leverage 5 -> 3".to_string(),
            "max_order_notional_usd 450 -> 300".to_string(),
            "risk.min_open_distance 0.065 -> 0.07".to_string(),
            "risk.reserve_usd 5 -> 20".to_string(),
            "risk.hedge_reserve_usd 10 -> 20".to_string(),
            "risk.auto_reduce true -> false".to_string(),
            "sizing.dynamic true -> false".to_string(),
        ]
    );
    assert!(!c.dynamic_caps && !c.risk.auto_reduce);
    // negative hedge_reserve_usd (= use reserve_usd) is untouched; truthiness of allow_* keys
    let mut c = cfg_with(100.0, 3, 100.0, "true", 0.5, true, 0.07, ", dynamic: true");
    c.risk.hedge_reserve_usd = -1.0;
    let lim = y("symbols: {TKN: {max_position_usd: 600, max_leverage: 3}}\nallow_dynamic_caps: 'false'\n");
    assert!(limits::enforce(&mut c, "TKN", &lim).expect("enforce").is_empty());
    assert_eq!(c.risk.hedge_reserve_usd, -1.0);
    assert!(c.dynamic_caps); // PY-QUIRK §3.4: the string 'false' is truthy
}

/// Enforce half of test_hard_limits.py:63 on the test_engine `make_cfg` config (ABC, lighter-rh).
#[test]
fn test_dynamic_cap_hard_limit_enforce_part() {
    let mut c = load(
        "\nthresholds:\n  midline_bps: 5.0\n  upper_bps: 4.0\n  lower_bps: 3.0\n\nexecution:\n  premium_persist_sec: 0.0\n  hedge_quiet_sec: 0.0\n  no_open_windows_et: \"\"\n  no_trade_windows_et: \"\"\n\n",
        "ABC",
        "lighter-rh",
    )
    .expect("make_cfg");
    c.dynamic_caps = true;
    let out = limits::enforce(
        &mut c,
        "ABC",
        &y("symbols: {ABC: {max_position_usd: 1000, max_leverage: 5}}\nallow_dynamic_caps: true\n"),
    )
    .expect("enforce");
    assert!(c.dynamic_caps && c.hard_cap_usd == 1000.0);
    // side effects: max_order 500 -> 300 (default limit), no_loss and risk forced on
    assert_eq!(c.max_order_notional, 300.0);
    assert!(c.no_loss_exit && c.risk.enabled);
    assert_eq!(
        out,
        vec![
            "max_order_notional_usd 500 -> 300".to_string(),
            "no_loss_exit false -> true".to_string(),
            "risk.enabled false -> true".to_string(),
        ]
    );
}

#[test]
fn hard_limits_apply_and_log_lines() {
    let d = tmp_dir();
    let p = d.join("hl.yaml");
    std::fs::write(&p, LIMITS).expect("write");
    let ps = p.to_string_lossy().to_string();
    entropy_arb_rs::logfmt::capture_start();
    let mut c = cfg_with(5000.0, 3, 200.0, "true", 0.5, true, 0.07, "");
    let out = limits::apply_and_log(&mut c, "TKN", Some(&ps)).expect("applied");
    assert_eq!(out.len(), 2);
    let lines = entropy_arb_rs::logfmt::capture_take();
    assert_eq!(lines.len(), 3, "{lines:?}");
    assert!(lines[0].contains(" CRITICAL root: [LIMITS] TKN clamped to the hard limit: ENTROPY max_position_usd 5000 -> 600"), "{}", lines[0]);
    assert!(lines[1].contains(" CRITICAL root: [LIMITS] TKN clamped to the hard limit: LIGHTER max_position_usd 5000 -> 600"));
    assert!(lines[2].contains(&format!(" INFO    root: [LIMITS] TKN checked against {ps} (2 clamped)")), "{}", lines[2]);
    // missing file: CRITICAL "[LIMITS] <HardLimitError>" and the error is returned (caller exits 2)
    let missing = d.join("missing.yaml").to_string_lossy().to_string();
    let err = limits::apply_and_log(&mut c, "TKN", Some(&missing)).expect_err("refused");
    assert!(matches!(err, LimitsError::Limit(_)));
    let lines = entropy_arb_rs::logfmt::capture_take();
    assert_eq!(lines.len(), 1);
    assert!(lines[0].contains(&format!(" CRITICAL root: [LIMITS] hard limits file {missing} missing \u{2014} live trading refused")));
}

// ------------------------------------------------------------------------------------------------
// test_sizing.py
// ------------------------------------------------------------------------------------------------

#[test]
fn test_cap_follows_the_weaker_venue() {
    approx(sizing::deployable(550.0, 550.0, 20.0, 50.0), 500.0);
    approx(sizing::dynamic_cap(0.35, 500.0, 5.0), 875.0);
    approx(sizing::deployable(600.0, 480.0, 20.0, 50.0), 430.0);
    approx(sizing::dynamic_cap(0.35, 430.0, 5.0), 752.5);
    approx(sizing::deployable(600.0, 40.0, 20.0, 50.0), 0.0);
    approx(sizing::dynamic_cap(0.35, 0.0, 5.0), 0.0);
    approx(sizing::dynamic_cap(0.0, 500.0, 5.0), 0.0);
    // CPython max(0.0, nan) == 0.0 (spec §8.10 says NaN; the faithful value is 0)
    assert_eq!(sizing::dynamic_cap(f64::NAN, 500.0, 3.0), 0.0);
    assert_eq!(sizing::dynamic_cap(0.5, 100.0, 0.0), 50.0); // leverage floored at 1
}

#[test]
fn test_weights_file_roundtrip_and_validation() {
    let d = tmp_dir();
    let p = d.join("weights.yaml");
    std::fs::write(&p, "buffer_hl: 20\nbuffer_lighter: 50\nweights:\n  DEF: 0.35\n  ghi: 0.20\n").expect("write");
    let w = sizing::load_weights(&p).expect("ok").expect("some");
    assert_eq!(w.weights, vec![("DEF".to_string(), 0.35), ("GHI".to_string(), 0.20)]);
    assert!(w.buffer_entropy == 20.0 && w.buffer_hedge == 50.0);
    std::fs::write(&p, "weights:\n  DEF: -1\n").expect("write");
    assert_eq!(sizing::load_weights(&p).expect("ok"), None);
    assert_eq!(sizing::load_weights(&d.join("missing.yaml")).expect("ok"), None);
    // empty weights -> None; default buffers 20/50; aliases
    std::fs::write(&p, "weights: {}\n").expect("write");
    assert_eq!(sizing::load_weights(&p).expect("ok"), None);
    std::fs::write(&p, "weights: {A: 1}\n").expect("write");
    let w = sizing::load_weights(&p).expect("ok").expect("some");
    assert!(w.buffer_entropy == 20.0 && w.buffer_hedge == 50.0);
    std::fs::write(&p, "buffer_entropy: 7\nbuffer_hedge: 9\nweights: {A: 1}\n").expect("write");
    let w = sizing::load_weights(&p).expect("ok").expect("some");
    assert!(w.buffer_entropy == 7.0 && w.buffer_hedge == 9.0);
    std::fs::write(&p, "buffer_hl: 1\nbuffer_entropy: 7\nweights: {A: 1}\n").expect("write");
    assert_eq!(sizing::load_weights(&p).expect("ok").expect("some").buffer_entropy, 1.0);
    // upper-case collision: later wins, first position kept; weight 0 is valid (close-only)
    std::fs::write(&p, "weights: {tkn: 0.5, X: 0, TKN: 0.9}\n").expect("write");
    let w = sizing::load_weights(&p).expect("ok").expect("some");
    assert_eq!(w.weights, vec![("TKN".to_string(), 0.9), ("X".to_string(), 0.0)]);
    assert_eq!(w.get("TKN"), Some(0.9));
    // YAML syntax error -> None
    std::fs::write(&p, "weights: {TKN: [\n").expect("write");
    assert_eq!(sizing::load_weights(&p).expect("ok"), None);
}

/// config.md CC-1 / §4.1: coercion edge cases.
#[test]
fn weights_coercion_edge_cases() {
    let d = tmp_dir();
    let p = d.join("weights.yaml");
    let lw = |text: &str| -> Result<Option<Weights>, sizing::WeightsError> {
        std::fs::write(&p, text).expect("write");
        sizing::load_weights(&p)
    };
    assert_eq!(lw("weights: {TKN: yes}\n").expect("ok").map(|w| w.weights), Some(vec![("TKN".to_string(), 1.0)]));
    assert_eq!(lw("weights: {TKN: '0.8'}\n").expect("ok").map(|w| w.weights), Some(vec![("TKN".to_string(), 0.8)]));
    assert!(lw("weights: {TKN: abc}\n").is_err()); // ValueError escapes -> "dynamic cap update failed"
    assert!(lw("weights: {TKN: null}\n").is_err()); // TypeError
    assert!(lw("buffer_hl: null\nweights: {TKN: 1}\n").is_err());
    assert!(lw("- 1\n").is_err()); // root not a mapping
    assert!(lw("weights: [1]\n").is_err()); // weights not a mapping
    let w = lw("weights: {TKN: .nan}\n").expect("ok").expect("some"); // NaN passes the < 0 check
    assert!(w.weights[0].1.is_nan());
    assert_eq!(lw("").expect("ok"), None); // empty file -> {} -> no weights -> None
}

#[test]
fn test_ledger_claims_expire_and_ignore_own() {
    let p = tmp_dir().join("claims.json");
    let t = CLAIM_TTL_SEC;
    sizing::claim(&p, "JKL", "hedge", 21.0, Some(1000.0), t).expect("claim");
    sizing::claim(&p, "MNO", "hedge", 15.0, Some(1004.0), t).expect("claim");
    // file shape after two claims (json.dump default separators)
    assert_eq!(
        std::fs::read_to_string(&p).expect("read"),
        r#"[{"bot": "JKL", "venue": "hedge", "usd": 21.0, "ts": 1000.0}, {"bot": "MNO", "venue": "hedge", "usd": 15.0, "ts": 1004.0}]"#
    );
    sizing::claim(&p, "MNO", "entropy", 15.0, Some(1004.0), t).expect("claim");
    let oc = |bot: &str, venue: &str, now: f64| sizing::others_claims(&p, bot, venue, Some(now), t, true).expect("read");
    approx(oc("DEF", "hedge", 1005.0), 36.0);
    approx(oc("JKL", "hedge", 1005.0), 15.0); // not its own
    approx(oc("DEF", "entropy", 1005.0), 15.0);
    approx(oc("DEF", "hedge", 1012.0), 15.0); // JKL's expired
    approx(oc("DEF", "hedge", 1020.0), 0.0);
    sizing::claim(&p, "JKL", "hedge", 30.0, Some(1021.0), t).expect("claim"); // re-claim replaces
    approx(oc("DEF", "hedge", 1022.0), 30.0);
    // the 1021 claim purged every expired row
    assert_eq!(std::fs::read_to_string(&p).expect("read"), r#"[{"bot": "JKL", "venue": "hedge", "usd": 30.0, "ts": 1021.0}]"#);
    // the read-only (SHADOW) path gives the same numbers and never creates a file
    approx(sizing::others_claims(&p, "DEF", "hedge", Some(1022.0), t, false).expect("ro"), 30.0);
    let absent = tmp_dir().join("sub").join("none.json");
    assert_eq!(sizing::others_claims(&absent, "DEF", "hedge", Some(1.0), t, false).expect("ro"), 0.0);
    assert_eq!(sizing::others_claims(&absent, "DEF", "hedge", Some(1.0), t, true).expect("rw"), 0.0);
    assert!(!absent.exists());
}

#[test]
fn ledger_edge_cases() {
    let d = tmp_dir();
    let p = d.join("logs").join("margin_claims.json"); // dirname created on claim
    let t = CLAIM_TTL_SEC;
    // usd <= 0 is not recorded (and the file is not created)
    sizing::claim(&p, "TKN", "hedge", 0.0, Some(5.0), t).expect("claim");
    assert!(!p.exists());
    // a corrupt file is treated as [] and overwritten by the next claim
    std::fs::create_dir_all(p.parent().expect("parent")).expect("mkdir");
    std::fs::write(&p, "{not json").expect("write");
    assert_eq!(sizing::others_claims(&p, "A", "hedge", Some(10.0), t, true).expect("read"), 0.0);
    sizing::claim(&p, "TKN", "hedge", 12.5, Some(10.0), t).expect("claim");
    assert_eq!(std::fs::read_to_string(&p).expect("read"), r#"[{"bot": "TKN", "venue": "hedge", "usd": 12.5, "ts": 10.0}]"#);
    // a non-list JSON value is [] too
    std::fs::write(&p, r#"{"bot": "X"}"#).expect("write");
    assert_eq!(sizing::others_claims(&p, "A", "hedge", Some(10.0), t, true).expect("read"), 0.0);
    // foreign rows keep their own shape (ints stay ints, extra keys kept); future rows count
    std::fs::write(&p, r#"[{"bot": "X", "venue": "hedge", "usd": 7, "ts": 1000, "extra": "é"}]"#).expect("write");
    approx(sizing::others_claims(&p, "TKN", "hedge", Some(990.0), t, true).expect("read"), 7.0);
    sizing::claim(&p, "TKN", "entropy", 1.0, Some(995.0), t).expect("claim");
    assert_eq!(
        std::fs::read_to_string(&p).expect("read"),
        concat!(r#"[{"bot": "X", "venue": "hedge", "usd": 7, "ts": 1000, "extra": ""#, "\\", r#"u00e9"}, {"bot": "TKN", "venue": "entropy", "usd": 1.0, "ts": 995.0}]"#)
    );
    // missing ts counts as 0 -> expired; non-dict row raises (Python AttributeError)
    std::fs::write(&p, r#"[{"bot": "X", "venue": "hedge", "usd": 7}]"#).expect("write");
    assert_eq!(sizing::others_claims(&p, "TKN", "hedge", Some(990.0), t, true).expect("read"), 0.0);
    std::fs::write(&p, r#"[1]"#).expect("write");
    assert!(sizing::others_claims(&p, "TKN", "hedge", Some(990.0), t, true).is_err());
    // Ledger wrapper routes claims and reads to their own paths
    let led = sizing::Ledger { claim_path: d.join("shadow.json"), read_path: d.join("live.json"), read_locks: false };
    std::fs::write(&led.read_path, r#"[{"bot": "OTHER", "venue": "hedge", "usd": 3.0, "ts": 1e18}]"#).expect("write");
    approx(led.others_claims("TKN", "hedge").expect("read"), 3.0);
}

#[test]
fn sizing_engine_helpers() {
    // test_engine.py:847 numbers: frac 0.25, cap_frac 0.2, max_order 60, frees 240/240, cap 875, lev 5,
    // reserves 20/50, buffers 20/50, risk enabled
    let rc = config::RiskConf { enabled: true, reserve_usd: 20.0, hedge_reserve_usd: 50.0, ..config::RiskConf::default() };
    let w = Weights { weights: vec![("ABC".into(), 0.35)], buffer_entropy: 20.0, buffer_hedge: 50.0, mtime: 0.0 };
    let fe = sizing::free_after_buffers(240.0, 0.0, sizing::venue_buffer(Some(&w), false), sizing::venue_reserve(&rc, false), true);
    let fh = sizing::free_after_buffers(240.0, 0.0, sizing::venue_buffer(Some(&w), true), sizing::venue_reserve(&rc, true), true);
    assert_eq!((fe, fh), (220.0, 190.0));
    assert_eq!(sizing::order_usd(0.25, [fe, fh], 5, 60.0, 0.2, 875.0), (60.0, 60.0));
    assert_eq!(sizing::order_usd(0.25, [fe, fh], 5, 500.0, 0.2, 875.0), (175.0, 175.0));
    assert_eq!(sizing::order_usd(0.25, [fe, 50.0], 5, 500.0, 0.2, 875.0).0, 62.5);
    assert_eq!(sizing::order_usd(0.25, [fe, 5.0], 5, 500.0, 0.2, 875.0).0, 6.25);
    // :883 fixed caps, no weights -> buffers 0
    let rc2 = config::RiskConf { enabled: true, reserve_usd: 20.0, hedge_reserve_usd: 20.0, ..config::RiskConf::default() };
    let f = sizing::free_after_buffers(240.0, 0.0, sizing::venue_buffer(None, true), sizing::venue_reserve(&rc2, true), true);
    assert_eq!(f, 220.0);
    let (usd, ceil) = sizing::order_usd(0.25, [220.0, 220.0], 5, 500.0, 0.2, 931.0);
    assert!((usd - 186.2).abs() < 1e-9 && usd == ceil);
    // config.md §5.3 TKN worked example
    assert_eq!(sizing::order_usd(0.25, [980.0, 980.0], 3, 300.0, 0.2, 2449.02), (300.0, 300.0));
    // hysteresis
    assert!(sizing::order_log_due(None, 60.0));
    assert!(!sizing::order_log_due(Some(60.0), 70.0));
    assert!(sizing::order_log_due(Some(60.0), 175.0));
    assert!(sizing::cap_log_due(Some(875.0), 752.5));
    assert!(!sizing::cap_log_due(Some(875.0), 900.0));
    // reserve: negative hedge_reserve_usd -> reserve_usd
    let rc3 = config::RiskConf::default();
    assert_eq!(sizing::venue_reserve(&rc3, true), 20.0);
    assert_eq!(sizing::claim_usd(4.9995, 100.01, 5), 4.9995 * 100.01 / 5.0);
    assert!(sizing::ledger_on(false, 0.25) && sizing::ledger_on(true, 0.0) && !sizing::ledger_on(false, 0.0));
    assert!(sizing::equity_fresh(1120.0, Some(1000.0)) && !sizing::equity_fresh(1120.1, Some(1000.0)) && !sizing::equity_fresh(1.0e9, None));
}

#[test]
fn lighter_symbol_alias_maps_listed_names_only() {
    assert_eq!(config::lighter_symbol_alias("ABCX"), "ABCXUSD");
    assert_eq!(config::lighter_symbol_alias("TKN"), "TKN");
}

#[test]
fn test_entropy_fee_guard_config_and_validation() {
    use config::FeeGuardMode;
    let cfg = load(MINIMAL, "NVDA", "lighter").expect("default loads");
    assert_eq!(cfg.fee_guard, FeeGuardMode::Auto);
    assert!(FeeGuardMode::Auto.should_block("xyz"));
    assert!(!FeeGuardMode::Auto.should_block("io"));
    assert!(FeeGuardMode::Block.should_block("xyz"));
    assert!(FeeGuardMode::Block.should_block("io"));
    assert!(!FeeGuardMode::Warn.should_block("xyz"));
    assert!(!FeeGuardMode::Off.should_block("xyz"));

    for (raw, want) in [
        ("auto", FeeGuardMode::Auto),
        ("block", FeeGuardMode::Block),
        ("warn", FeeGuardMode::Warn),
        ("off", FeeGuardMode::Off),
        ("\"off\"", FeeGuardMode::Off),
    ] {
        let yaml = format!("{MINIMAL}\nentropy: {{dex: xyz, fee_guard: {raw}}}\n");
        let c = load(&yaml, "NVDA", "lighter").expect(raw);
        assert_eq!(c.fee_guard, want);
    }

    let bad = format!("{MINIMAL}\nentropy: {{dex: xyz, fee_guard: strict}}\n");
    let err = load(&bad, "NVDA", "lighter").unwrap_err();
    assert!(
        err.to_string().contains("entropy.fee_guard"),
        "expected entropy.fee_guard ConfigError, got: {err}"
    );
}
