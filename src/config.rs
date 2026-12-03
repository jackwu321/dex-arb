//! [B] Configuration: YAML schema + validation, defaults, credentials, `Config` (config.py).
//!
//! Spec: config.md §0 (effective values), §1 (startup order, env), §2 (config.py: dataclasses,
//! schema, `_validate`, `load_config` order, key->field table), §8 quirks, Critic additions.
//! Python: `entropy_arb/config.py` (lines cited per item).
//!
//! YAML dialect hazard (config.md §2.3): Python uses PyYAML `safe_load` = YAML 1.1 resolution
//! (`15:45` -> 945, `1e3` -> str, `yes/no/on/off` -> bool, `017` -> 15 octal, `0o17` -> str, `1_000` -> 1000,
//! duplicate keys -> last wins, empty doc -> None). `serde_yaml` is YAML 1.2 and gets these wrong, so
//! [`parse_yaml_py`] builds a [`YamlNode`] tree from `yaml_rust2` parser EVENTS and applies PyYAML's
//! implicit resolvers to plain scalars itself. The same parser serves hard_limits.yaml and weights.yaml.
//!
//! SHADOW mode never reads `.env` ([`EnvSource::None`]); the read-only identity (HL address, Lighter
//! account index) is injected from CLI flags by `main` into `VenueConf::{hl_creds, lighter_creds}`.

use std::path::{Path, PathBuf};

/// config.py:31
pub const HL_API_URL: &str = "https://api.hyperliquid.xyz";
/// config.py:32
pub const HL_WS_URL: &str = "wss://api.hyperliquid.xyz/ws";
/// config.py:34 (order matters for error text).
pub const HEDGE_VENUES: [&str; 4] = ["lighter", "lighter-rh", "tradexyz", "variational"];

/// config.py:52-55 `LighterProfile` (frozen).
#[derive(Debug, Clone, PartialEq)]
pub struct LighterProfile {
    pub name: String,
    pub api_url: String,
    pub ws_url: String,
    pub chain_id: i64,
}

/// `LIGHTER_PROFILES[hedge_venue]` (config.py:52-55): `lighter` -> mainnet/304, `lighter-rh` -> robinhood/466324.
pub fn lighter_profile(hedge_venue: &str) -> Option<LighterProfile> {
    let (name, api, ws, chain) = match hedge_venue {
        "lighter" => (
            "mainnet",
            "https://mainnet.zklighter.elliot.ai",
            "wss://mainnet.zklighter.elliot.ai/stream",
            304,
        ),
        "lighter-rh" => (
            "robinhood",
            "https://api.rh.lighter.xyz",
            "wss://api.rh.lighter.xyz/stream",
            466324,
        ),
        _ => return None,
    };
    Some(LighterProfile {
        name: name.to_string(),
        api_url: api.to_string(),
        ws_url: ws.to_string(),
        chain_id: chain,
    })
}

/// Entropy symbol -> Lighter market symbol, for markets whose names differ between the two venues
/// (exact case). Add your own entries here; unknown symbols map to themselves.
pub fn lighter_symbol_alias(symbol: &str) -> String {
    match symbol {
        "ABCX" => "ABCXUSD".to_string(), // example entry
        other => other.to_string(),
    }
}

/// `VAR_SYMBOL_ALIASES` (config.py:38): same table as Lighter. Not used by the default setup.
pub fn var_symbol_alias(symbol: &str) -> String {
    lighter_symbol_alias(symbol)
}

/// config.py:62-71. `complete` = account_index and api_key_index not None and non-empty key (index 0 ok).
#[derive(Clone, PartialEq, Default)]
pub struct LighterCreds {
    pub account_index: Option<i64>,
    pub api_key_index: Option<i64>,
    /// `repr=False`: never printed (Debug impl below redacts it).
    pub api_private_key: Option<String>,
}

impl LighterCreds {
    pub fn complete(&self) -> bool {
        self.account_index.is_some()
            && self.api_key_index.is_some()
            && self
                .api_private_key
                .as_deref()
                .is_some_and(|k| !k.is_empty())
    }
}

impl std::fmt::Debug for LighterCreds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LighterCreds")
            .field("account_index", &self.account_index)
            .field("api_key_index", &self.api_key_index)
            .finish_non_exhaustive()
    }
}

/// config.py:74-83. `complete` = both non-empty (master address mandatory even for an agent key).
#[derive(Clone, PartialEq, Default)]
pub struct HlCreds {
    /// `repr=False`.
    pub private_key: Option<String>,
    pub account_address: Option<String>,
}

impl HlCreds {
    pub fn complete(&self) -> bool {
        self.private_key.as_deref().is_some_and(|k| !k.is_empty())
            && self
                .account_address
                .as_deref()
                .is_some_and(|a| !a.is_empty())
    }
}

impl std::fmt::Debug for HlCreds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HlCreds")
            .field("account_address", &self.account_address)
            .finish_non_exhaustive()
    }
}

/// `VenueConf.kind` ("hl" | "lighter" | "variational").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfVenueKind {
    Hl,
    Lighter,
    Variational,
}

/// config.py:86-107. Mutable (hard limits mutate `cap_usd`).
#[derive(Debug, Clone, PartialEq)]
pub struct VenueConf {
    /// "entropy" | "hedge"
    pub key: String,
    pub kind: ConfVenueKind,
    /// log name: ENTROPY / LIGHTER / RH / XYZ / VAR
    pub label: String,
    pub symbol: String,
    /// taker fee (bps) — `taker_fee_bps` in YAML
    pub fee_bps: f64,
    /// maker fee (bps) — `maker_fee_bps` in YAML (v1 lead-lag books taker only, reserved)
    pub maker_fee_bps: f64,
    pub cap_usd: f64,
    pub orders_per_min: i64,
    pub hl_dex: String,
    pub hl_creds: Option<HlCreds>,
    pub lighter_profile: Option<LighterProfile>,
    pub lighter_creds: Option<LighterCreds>,
    pub var_wallet: Option<String>,
    pub var_ws_port: i64,
    pub var_rest_port: i64,
    pub var_cmd_port: i64,
    pub var_size_decimals: i64,
    pub var_max_slippage: f64,
}

/// config.py:110-128 (dataclass defaults are in `Default`).
#[derive(Debug, Clone, PartialEq)]
pub struct RiskConf {
    pub enabled: bool,
    pub min_open_distance: f64,
    pub reserve_usd: f64,
    /// < 0 means "use reserve_usd"
    pub hedge_reserve_usd: f64,
    pub topup_distance: f64,
    pub topup_target_distance: f64,
    pub hard_distance: f64,
    pub auto_topup: bool,
    pub auto_reduce: bool,
    pub reduce_frac: f64,
    pub topup_cooldown_sec: f64,
    pub reduce_block_sec: f64,
    pub stale_sec: f64,
    pub gate_fail_closed: bool,
}

impl Default for RiskConf {
    fn default() -> Self {
        RiskConf {
            enabled: false,
            min_open_distance: 0.07,
            reserve_usd: 20.0,
            hedge_reserve_usd: -1.0,
            topup_distance: 0.06,
            topup_target_distance: 0.10,
            hard_distance: 0.03,
            auto_topup: false,
            auto_reduce: false,
            reduce_frac: 0.5,
            topup_cooldown_sec: 300.0,
            reduce_block_sec: 600.0,
            stale_sec: 120.0,
            gate_fail_closed: false,
        }
    }
}

/// config.py:131-144. NOT USED BY the default setup (single-leg mode is not ported; config is still parsed/validated).
#[derive(Debug, Clone, PartialEq)]
pub struct SingleLegConf {
    pub enabled: bool,
    pub entry_bps: f64,
    pub exit_bps: f64,
    pub stop_bps: f64,
    pub time_stop_sec: f64,
    pub max_inventory_usd: f64,
    pub clip_usd: f64,
}

impl Default for SingleLegConf {
    fn default() -> Self {
        SingleLegConf {
            enabled: false,
            entry_bps: 3.0,
            exit_bps: 0.0,
            stop_bps: 10.0,
            time_stop_sec: 60.0,
            max_inventory_usd: 300.0,
            clip_usd: 100.0,
        }
    }
}

/// Lead-lag directional arbitrage configuration (`lead_lag:` top-level section).
/// Defaults are the conservative values documented in `docs/lead-lag-plan.md` §5.3; the whole feature
/// is OFF unless `enabled: true`.
#[derive(Debug, Clone, PartialEq)]
pub struct LeadLagConf {
    pub enabled: bool,
    /// "entropy" | "hedge" | "auto"
    pub leader_mode: String,
    /// "mid" | "micro"
    pub price_source: String,
    // estimator
    pub stats_window_sec: f64,
    pub basis_window_sec: f64,
    pub grid_ms: i64,
    pub max_lag_sec: f64,
    pub stats_refresh_sec: f64,
    pub min_grid_samples: i64,
    pub min_basis_samples: i64,
    pub require_empirical_edge: bool,
    pub min_llr: f64,
    pub min_lead_corr: f64,
    pub min_impulse_samples: i64,
    pub min_follow_beta: f64,
    pub min_hit_rate: f64,
    pub prior_beta: f64,
    pub beta_cap: f64,
    pub empirical_horizon_sec: f64,
    pub empirical_max_events: i64,
    // entry signal / costs
    pub impulse_window_sec: f64,
    pub min_impulse_bps: f64,
    pub min_impulse_zscore: f64,
    pub vol_floor_bps: f64,
    pub signal_persist_sec: f64,
    pub max_leader_retrace_frac: f64,
    pub min_disloc_bps: f64,
    pub max_follower_caught_frac: f64,
    pub min_net_edge_bps: f64,
    pub latency_slip_buffer_bps: f64,
    /// Expected order-to-fill latency (ms) when Entropy (HL/XYZ) is the follower (Tokyo default 150ms).
    pub entropy_order_latency_ms: f64,
    /// Expected order-to-fill latency (ms) when Hedge (Lighter) is the follower (Tokyo default 305ms).
    pub hedge_order_latency_ms: f64,
    /// Cold-start prior feed age (ms) for Entropy (HL/XYZ) until `min_feed_age_samples` arrive (Tokyo default 225ms).
    pub entropy_feed_age_prior_ms: f64,
    /// Cold-start prior feed age (ms) for Hedge (Lighter) until `min_feed_age_samples` arrive (Tokyo default 5ms).
    pub hedge_feed_age_prior_ms: f64,
    /// Minimum exchange-stamped feed-age samples before switching from prior to measured p50 (default 50).
    pub min_feed_age_samples: i64,
    /// Max exchange-time age (ms) of the leader's latest sample (0 = off; Tokyo default 1500ms).
    pub max_leader_ex_age_ms: f64,
    /// Max exchange-time age (ms) of the follower's latest sample (0 = off; Tokyo default 1500ms).
    pub max_follower_ex_age_ms: f64,
    pub entry_slippage_bps: f64,
    pub max_follower_spread_bps: f64,
    pub max_leader_spread_bps: f64,
    pub max_volatility_bps: f64,
    // sizing / exits
    pub max_position_usd: f64,
    pub max_order_notional_usd: f64,
    pub min_hold_sec: f64,
    pub max_hold_sec: f64,
    pub adaptive_timeout_mult: f64,
    pub take_fraction: f64,
    pub take_profit_bps: f64,
    pub tp_capture_frac: f64,
    pub min_tp_bps: f64,
    pub converge_exit_bps: f64,
    pub trailing_activate_bps: f64,
    pub trailing_drawdown_bps: f64,
    pub leader_reversal_stop_bps: f64,
    pub leader_retrace_stop_bps: f64,
    pub disloc_vanish_bps: f64,
    pub adverse_stop_bps: f64,
    pub exit_slippage_bps: f64,
    pub stop_slippage_bps: f64,
    pub max_exit_slippage_bps: f64,
    pub exit_retry_sec: f64,
    pub max_exit_retries: i64,
    pub leader_stale_exit_sec: f64,
    // risk / cooldowns
    pub post_trade_cooldown_sec: f64,
    pub post_loss_cooldown_sec: f64,
    pub max_consecutive_losses: i64,
    pub loss_cooldown_sec: f64,
    pub daily_loss_stop_usd: f64,
    pub flatten_on_shutdown: bool,
}

impl Default for LeadLagConf {
    fn default() -> Self {
        LeadLagConf {
            enabled: false,
            leader_mode: "auto".to_string(),
            price_source: "mid".to_string(),
            stats_window_sec: 300.0,
            basis_window_sec: 600.0,
            grid_ms: 250,
            max_lag_sec: 3.0,
            stats_refresh_sec: 5.0,
            min_grid_samples: 120,
            min_basis_samples: 30,
            require_empirical_edge: true,
            min_llr: 1.3,
            min_lead_corr: 0.15,
            min_impulse_samples: 10,
            min_follow_beta: 0.35,
            min_hit_rate: 0.5,
            prior_beta: 0.65,
            beta_cap: 0.85,
            empirical_horizon_sec: 5.0,
            empirical_max_events: 100,
            impulse_window_sec: 1.0,
            min_impulse_bps: 5.0,
            min_impulse_zscore: 1.5,
            vol_floor_bps: 1.0,
            signal_persist_sec: 0.1,
            max_leader_retrace_frac: 0.3,
            min_disloc_bps: 4.0,
            max_follower_caught_frac: 0.4,
            min_net_edge_bps: 2.0,
            latency_slip_buffer_bps: 1.0,
            entropy_order_latency_ms: 150.0,
            hedge_order_latency_ms: 305.0,
            entropy_feed_age_prior_ms: 225.0,
            hedge_feed_age_prior_ms: 5.0,
            min_feed_age_samples: 50,
            max_leader_ex_age_ms: 1500.0,
            max_follower_ex_age_ms: 1500.0,
            entry_slippage_bps: 2.0,
            max_follower_spread_bps: 15.0,
            max_leader_spread_bps: 15.0,
            max_volatility_bps: 40.0,
            max_position_usd: 200.0,
            max_order_notional_usd: 100.0,
            min_hold_sec: 0.25,
            max_hold_sec: 10.0,
            adaptive_timeout_mult: 0.0,
            take_fraction: 0.5,
            take_profit_bps: 12.0,
            tp_capture_frac: 0.75,
            min_tp_bps: 1.5,
            converge_exit_bps: 1.0,
            trailing_activate_bps: 4.0,
            trailing_drawdown_bps: 2.0,
            leader_reversal_stop_bps: 3.0,
            leader_retrace_stop_bps: 5.0,
            disloc_vanish_bps: 0.5,
            adverse_stop_bps: 8.0,
            exit_slippage_bps: 4.0,
            stop_slippage_bps: 15.0,
            max_exit_slippage_bps: 50.0,
            exit_retry_sec: 0.3,
            max_exit_retries: 5,
            leader_stale_exit_sec: 2.0,
            post_trade_cooldown_sec: 2.0,
            post_loss_cooldown_sec: 10.0,
            max_consecutive_losses: 4,
            loss_cooldown_sec: 300.0,
            daily_loss_stop_usd: 50.0,
            flatten_on_shutdown: true,
        }
    }
}

impl LeadLagConf {
    /// Configured order-to-fill latency (seconds) when `follower` receives our order.
    pub fn order_latency_sec(&self, follower: crate::venue::VenueId) -> f64 {
        let ms = match follower {
            crate::venue::VenueId::Entropy => self.entropy_order_latency_ms,
            crate::venue::VenueId::Hedge => self.hedge_order_latency_ms,
        };
        ms.max(0.0) / 1000.0
    }

    /// Cold-start prior feed age (ms) used for `follower` until `min_feed_age_samples`
    /// exchange-stamped observations have been collected.
    pub fn feed_age_prior_ms(&self, follower: crate::venue::VenueId) -> f64 {
        let ms = match follower {
            crate::venue::VenueId::Entropy => self.entropy_feed_age_prior_ms,
            crate::venue::VenueId::Hedge => self.hedge_feed_age_prior_ms,
        };
        ms.max(0.0)
    }
}

/// Startup live fee check mode (`entropy.fee_guard`, default `auto`):
/// * `Auto` — block new opens when `configured < live` on `dex: xyz`; warn-only on other dexes (e.g. `io` rebates).
/// * `Block` — always block new opens when `configured < live` on any dex.
/// * `Warn` — check and log warning if `configured < live`, never block opens.
/// * `Off` — skip the startup live fee check entirely.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FeeGuardMode {
    #[default]
    Auto,
    Block,
    Warn,
    Off,
}

impl FeeGuardMode {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "auto" => Some(Self::Auto),
            "block" => Some(Self::Block),
            "warn" => Some(Self::Warn),
            "off" => Some(Self::Off),
            _ => None,
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Block => "block",
            Self::Warn => "warn",
            Self::Off => "off",
        }
    }
    /// Whether a fee mismatch (`configured < live`) blocks new opens for `hl_dex`.
    pub fn should_block(self, hl_dex: &str) -> bool {
        match self {
            Self::Auto => hl_dex == "xyz",
            Self::Block => true,
            Self::Warn | Self::Off => false,
        }
    }
}

/// config.py:147-258. Field names = Python names. `midline_bps` (and the dual-track fields) are MUTATED
/// at runtime by the midline code (engine.py:2106-2145), which is why the engine keeps `Config` in a
/// `RefCell`. Defaults applied by `load_config` are in config.md §2.5.
#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    pub symbol: String,
    pub hedge_venue: String,
    pub entropy: VenueConf,
    pub hedge: VenueConf,
    // thresholds
    pub midline_bps: f64,
    pub upper_bps: f64,
    pub lower_bps: f64,
    pub midline_window_h: f64,
    pub midline_refresh_min: f64,
    pub dual_track: bool,
    pub midline_sell_bps: f64,
    /// `-float(midline)`: -0.0 for the default setup (keep the signed zero).
    pub midline_buy_bps: f64,
    pub close_bps: Option<f64>,
    /// Rolling band (config.py:164-167): upper = lower = band_k x median |premium - midline| over
    /// `band_window_h`, clamped to [`band_min_bps` (or configured band if None), `band_max_bps`].
    /// None = fixed band.
    pub band_k: Option<f64>,
    pub band_window_h: f64,
    pub band_min_bps: Option<f64>,
    pub band_max_bps: f64,
    // sizing
    pub take_fraction: f64,
    pub max_order_notional: f64,
    pub min_order_notional: f64,
    // inventory ladder
    pub inventory_scale_bps: f64,
    pub inventory_floor_frac: f64,
    // execution
    pub premium_persist_sec: f64,
    pub cooldown_sec: f64,
    pub settle_timeout_sec: f64,
    pub leg_slippage_bps: f64,
    pub hedge_slippage_bps: f64,
    /// < 0 = leg_slippage_bps
    pub hedge_leg_slippage_bps: f64,
    pub net_tolerance_base: f64,
    pub max_consecutive_errors: i64,
    pub rate_limit_pause_sec: f64,
    pub staleness_sec: f64,
    /// Data-age gate, 0 = off: newest APPLIED book frame of each venue no older than this,
    /// and that frame's exchange timestamp no more than `data_lag_sec` behind our clock when it arrived.
    pub entropy_data_gap_sec: f64,
    pub hedge_data_gap_sec: f64,
    pub data_lag_sec: f64,
    /// Opening pause, 0 = off: `open_pause_misses` first-attempt hedge misses
    /// within `open_pause_miss_window_sec`, or the Lighter mid ranging more than `open_pause_range_bps`
    /// over the last `open_pause_range_sec`, stops OPENING slices for `open_pause_sec`. Closes still run.
    pub open_pause_misses: i64,
    pub open_pause_miss_window_sec: f64,
    pub open_pause_range_bps: f64,
    pub open_pause_range_sec: f64,
    pub open_pause_sec: f64,
    pub reconcile_sec: f64,
    pub venue_probe_sec: f64,
    pub http_keepalive_sec: f64,
    pub leverage: i64,
    pub max_one_leg_events: i64,
    pub hedge_quiet_sec: f64,
    pub chase_attempts: i64,
    pub chase_giveback_bps: f64,
    /// One-leg wait/retry (Rust-only behaviour): 0 = the Python chase as before.
    pub oneleg_wait_sec: f64,
    pub oneleg_retry_sec: f64,
    /// an opening retry may fill only while the pair stays >= this many bps from the midline
    pub oneleg_open_edge_bps: f64,
    /// stop waiting when Entropy moves this many bps against the revert
    pub oneleg_abort_bps: f64,
    /// first hedge send of an OPENING slice: the looser of the 8 bps bound and the edge bound
    pub hedge_open_edge_bound: bool,
    /// no-loss close repair of the Python engine (`_nl_unwind`, its `_nl_chase_limit` chase), on by
    /// default like the Python engine (no key there); false = the older close-gap repair (`close_gap_no_loss`)
    pub no_loss_unwind: bool,
    pub batch_legs: bool,
    pub no_open_windows_et: String,
    pub no_trade_windows_et: String,
    pub io_momentum_sec: f64,
    pub io_momentum_bps: f64,
    pub use_bbo: bool,
    pub midline_refresh_sec: f64,
    pub midline_window_hours: f64,
    pub midline_min_change_bps: f64,
    pub midline_alert_bps: f64,
    pub halt_resume_sec: f64,
    pub net_trade_tolerance_usd: f64,
    // recorder
    pub recorder_enabled: bool,
    pub recorder_csv: String,
    // logging
    pub log_level: String,
    pub status_interval_sec: f64,
    pub trades_csv: String,
    pub dashboard: bool,
    pub log_file: String,
    pub risk: RiskConf,
    pub single_leg: SingleLegConf,
    pub lead_lag: LeadLagConf,
    pub no_loss_exit: bool,
    pub exit_min_edge_bps: f64,
    pub take_profit_bps: f64,
    /// config.py:226: the take-profit TRIGGERS (lot pick) this far beyond take_profit_bps.
    pub take_profit_margin_bps: f64,
    pub entropy_first: bool,
    pub dynamic_caps: bool,
    /// set by `limits::enforce` (0 = no ceiling)
    pub hard_cap_usd: f64,
    pub weights_file: String,
    pub order_margin_frac: f64,
    pub order_cap_frac: f64,
    pub edge_scale_full_bps: f64,
    pub edge_scale_min_frac: f64,
    pub hl_api_url: String,
    pub hl_ws_url: String,
    pub fee_guard: FeeGuardMode,
}

impl Config {
    /// config.py:248-258 `creds_complete`.
    pub fn creds_complete(&self) -> bool {
        for v in [&self.entropy, &self.hedge] {
            match v.kind {
                ConfVenueKind::Hl => {
                    if !v.hl_creds.as_ref().is_some_and(|c| c.complete()) {
                        return false;
                    }
                }
                ConfVenueKind::Lighter => {
                    if !v.lighter_creds.as_ref().is_some_and(|c| c.complete()) {
                        return false;
                    }
                }
                ConfVenueKind::Variational => {
                    if v.var_wallet.as_deref().is_none_or(|w| w.is_empty()) {
                        return false;
                    }
                }
            }
        }
        true
    }
}

/// `ConfigError` (config.py, subclass of ValueError) -> main prints `config error: {e}` and exits 2.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[error("{0}")]
pub struct ConfigError(pub String);

/// Everything `load_config` can fail with. `Config` -> exit 2; `Other` (YAML syntax error, bad env int,
/// I/O) -> Python would print a traceback and exit 1.
#[derive(Debug, thiserror::Error)]
pub enum LoadError {
    #[error("{0}")]
    Config(#[from] ConfigError),
    #[error("{0}")]
    Other(String),
}

/// Where credentials come from.
#[derive(Debug, Clone, PartialEq)]
pub enum EnvSource {
    /// SHADOW: `.env` is never opened; `os.environ` is not consulted for credentials either.
    None,
    /// LIVE: `load_dotenv(path, override=True)` semantics (python-dotenv: `export`, quotes, `#` comments,
    /// `${VAR}` interpolation; a missing file is silently nothing) BEFORE anything reads env.
    DotEnv { path: PathBuf },
}

/// PyYAML `safe_load` value model (YAML 1.1 resolution). Map keeps file order; duplicate keys: last wins
/// but the FIRST position is kept (Python dict semantics).
#[derive(Debug, Clone, PartialEq)]
pub enum YamlNode {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    Seq(Vec<YamlNode>),
    Map(Vec<(YamlNode, YamlNode)>),
}

impl YamlNode {
    /// `dict.get(key)` for a string key on a Map (None for non-maps / missing).
    pub fn get(&self, key: &str) -> Option<&YamlNode> {
        match self {
            YamlNode::Map(pairs) => pairs
                .iter()
                .find(|(k, _)| matches!(k, YamlNode::Str(s) if s == key))
                .map(|(_, v)| v),
            _ => None,
        }
    }

    /// `key in d` for a string key (false for non-maps).
    pub fn contains_key(&self, key: &str) -> bool {
        self.get(key).is_some()
    }

    /// Python `repr()` of the value as `{val!r}` in config errors (`'abc'`, `None`, `True`, `3.0`, `[1, 2]`, `{'a': 1}`).
    pub fn py_repr(&self) -> String {
        match self {
            YamlNode::Null => "None".to_string(),
            YamlNode::Bool(true) => "True".to_string(),
            YamlNode::Bool(false) => "False".to_string(),
            YamlNode::Int(i) => i.to_string(),
            YamlNode::Float(f) => crate::pyfmt::repr_f64(*f),
            YamlNode::Str(s) => crate::pyfmt::repr_str(s),
            YamlNode::Seq(items) => {
                let parts: Vec<String> = items.iter().map(|n| n.py_repr()).collect();
                format!("[{}]", parts.join(", "))
            }
            YamlNode::Map(pairs) => {
                let parts: Vec<String> = pairs
                    .iter()
                    .map(|(k, v)| format!("{}: {}", k.py_repr(), v.py_repr()))
                    .collect();
                format!("{{{}}}", parts.join(", "))
            }
        }
    }

    /// Python `str()` of the value (`f"{key}"`): a str prints as-is, everything else like `repr()`.
    pub fn py_str(&self) -> String {
        match self {
            YamlNode::Str(s) => s.clone(),
            other => other.py_repr(),
        }
    }

    /// Python truthiness (hard_limits `limits.get("allow_dynamic_caps")` is a truthiness test).
    pub fn truthy(&self) -> bool {
        match self {
            YamlNode::Null => false,
            YamlNode::Bool(b) => *b,
            YamlNode::Int(i) => *i != 0,
            YamlNode::Float(f) => *f != 0.0, // NaN is truthy (NaN != 0.0)
            YamlNode::Str(s) => !s.is_empty(),
            YamlNode::Seq(v) => !v.is_empty(),
            YamlNode::Map(v) => !v.is_empty(),
        }
    }

    /// Python type name (for the TypeError texts of `float()`/`int()`).
    pub fn py_type_name(&self) -> &'static str {
        match self {
            YamlNode::Null => "NoneType",
            YamlNode::Bool(_) => "bool",
            YamlNode::Int(_) => "int",
            YamlNode::Float(_) => "float",
            YamlNode::Str(_) => "str",
            YamlNode::Seq(_) => "list",
            YamlNode::Map(_) => "dict",
        }
    }

    /// Python `float(x)`. `Err` = the Python exception text (`ValueError`/`TypeError`), i.e. a traceback
    /// path in Python (never a ConfigError).
    pub fn py_float(&self) -> Result<f64, String> {
        match self {
            YamlNode::Int(i) => Ok(*i as f64),
            YamlNode::Float(f) => Ok(*f),
            YamlNode::Bool(b) => Ok(if *b { 1.0 } else { 0.0 }),
            YamlNode::Str(s) => crate::pyfmt::py_float_parse(s).ok_or_else(|| {
                format!(
                    "ValueError: could not convert string to float: {}",
                    crate::pyfmt::repr_str(s)
                )
            }),
            other => Err(format!(
                "TypeError: float() argument must be a string or a real number, not '{}'",
                other.py_type_name()
            )),
        }
    }

    /// Python `int(x)`. `Err` = the Python exception text.
    pub fn py_int(&self) -> Result<i64, String> {
        match self {
            YamlNode::Int(i) => Ok(*i),
            YamlNode::Bool(b) => Ok(*b as i64),
            YamlNode::Float(f) => {
                if f.is_nan() {
                    Err("ValueError: cannot convert float NaN to integer".to_string())
                } else if f.is_infinite() {
                    Err("OverflowError: cannot convert float infinity to integer".to_string())
                } else {
                    Ok(f.trunc() as i64)
                }
            }
            YamlNode::Str(s) => crate::pyfmt::py_int_parse(s)
                .ok_or_else(|| format!("ValueError: invalid literal for int() with base 10: {}", crate::pyfmt::repr_str(s))),
            other => Err(format!(
                "TypeError: int() argument must be a string, a bytes-like object or a real number, not '{}'",
                other.py_type_name()
            )),
        }
    }

    /// Python `dict.items()` view for a Map; `None` for anything else.
    pub fn as_map(&self) -> Option<&[(YamlNode, YamlNode)]> {
        match self {
            YamlNode::Map(p) => Some(p),
            _ => None,
        }
    }

    fn is_unhashable(&self) -> bool {
        matches!(self, YamlNode::Seq(_) | YamlNode::Map(_))
    }
}

/// Python `==` between two hashable dict keys (`1 == 1.0 == True`, NaN never equal).
fn py_key_eq(a: &YamlNode, b: &YamlNode) -> bool {
    fn num(n: &YamlNode) -> Option<f64> {
        match n {
            YamlNode::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
            YamlNode::Int(i) => Some(*i as f64),
            YamlNode::Float(f) => Some(*f),
            _ => None,
        }
    }
    match (a, b) {
        (YamlNode::Int(x), YamlNode::Int(y)) => x == y,
        (YamlNode::Str(x), YamlNode::Str(y)) => x == y,
        (YamlNode::Null, YamlNode::Null) => true,
        _ => match (num(a), num(b)) {
            (Some(x), Some(y)) => x == y,
            _ => false,
        },
    }
}

/// Python dict construction from pairs in order: a repeated key keeps the FIRST key object and position
/// and takes the LAST value.
fn py_dict_from_pairs(pairs: Vec<(YamlNode, YamlNode)>) -> Vec<(YamlNode, YamlNode)> {
    let mut out: Vec<(YamlNode, YamlNode)> = Vec::with_capacity(pairs.len());
    for (k, v) in pairs {
        if let Some(slot) = out.iter_mut().find(|(ek, _)| py_key_eq(ek, &k)) {
            slot.1 = v;
        } else {
            out.push((k, v));
        }
    }
    out
}

/// Error from the YAML layer (syntax error = Python `yaml.YAMLError`).
#[derive(Debug, Clone, thiserror::Error)]
#[error("yaml: {0}")]
pub struct YamlError(pub String);

/// The event type the PyYAML-1.1 resolver consumes (pins the yaml-rust2 API this crate is built on).
pub type YamlEvent = yaml_rust2::parser::Event;

struct EventSink {
    events: Vec<YamlEvent>,
}

impl yaml_rust2::parser::EventReceiver for EventSink {
    fn on_event(&mut self, ev: YamlEvent) {
        self.events.push(ev);
    }
}

const YAML_TAG_PREFIX: &str = "tag:yaml.org,2002:";

/// PyYAML 1.1 implicit resolvers (yaml/resolver.py), applied in registration order.
mod resolve {
    use regex::Regex;
    use std::sync::OnceLock;

    fn re(cell: &'static OnceLock<Option<Regex>>, pat: &str) -> Option<&'static Regex> {
        cell.get_or_init(|| Regex::new(pat).ok()).as_ref()
    }

    pub fn is_bool(s: &str) -> bool {
        matches!(
            s,
            "yes"
                | "Yes"
                | "YES"
                | "no"
                | "No"
                | "NO"
                | "true"
                | "True"
                | "TRUE"
                | "false"
                | "False"
                | "FALSE"
                | "on"
                | "On"
                | "ON"
                | "off"
                | "Off"
                | "OFF"
        )
    }
    pub fn is_float(s: &str) -> bool {
        static C: OnceLock<Option<Regex>> = OnceLock::new();
        re(
            &C,
            r"^(?:[-+]?(?:[0-9][0-9_]*)\.[0-9_]*(?:[eE][-+][0-9]+)?|\.[0-9][0-9_]*(?:[eE][-+][0-9]+)?|[-+]?[0-9][0-9_]*(?::[0-5]?[0-9])+\.[0-9_]*|[-+]?\.(?:inf|Inf|INF)|\.(?:nan|NaN|NAN))$",
        )
        .is_some_and(|r| r.is_match(s))
    }
    pub fn is_int(s: &str) -> bool {
        static C: OnceLock<Option<Regex>> = OnceLock::new();
        re(
            &C,
            r"^(?:[-+]?0b[0-1_]+|[-+]?0[0-7_]+|[-+]?(?:0|[1-9][0-9_]*)|[-+]?0x[0-9a-fA-F_]+|[-+]?[1-9][0-9_]*(?::[0-5]?[0-9])+)$",
        )
        .is_some_and(|r| r.is_match(s))
    }
    pub fn is_null(s: &str) -> bool {
        matches!(s, "~" | "null" | "Null" | "NULL" | "")
    }
    pub fn is_timestamp(s: &str) -> bool {
        static C: OnceLock<Option<Regex>> = OnceLock::new();
        re(
            &C,
            r"^(?:[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]|[0-9][0-9][0-9][0-9]-[0-9][0-9]?-[0-9][0-9]?(?:[Tt]|[ \t]+)[0-9][0-9]?:[0-9][0-9]:[0-9][0-9](?:\.[0-9]*)?(?:[ \t]*(?:Z|[-+][0-9][0-9]?(?::[0-9][0-9])?))?)$",
        )
        .is_some_and(|r| r.is_match(s))
    }
}

/// `SafeConstructor.construct_yaml_int`.
fn construct_int(raw: &str) -> Result<YamlNode, YamlError> {
    let bad = || YamlError(format!("ValueError: invalid literal for int(): {raw:?}"));
    let mut v: String = raw.chars().filter(|c| *c != '_').collect();
    let mut sign: i128 = 1;
    if v.starts_with('-') {
        sign = -1;
    }
    if v.starts_with('-') || v.starts_with('+') {
        v.remove(0);
    }
    let parse_radix = |digits: &str, radix: u32| -> Result<i128, YamlError> {
        if digits.is_empty() {
            return Err(bad());
        }
        i128::from_str_radix(digits, radix).map_err(|_| bad())
    };
    let mag: i128 = if v == "0" {
        0
    } else if let Some(d) = v.strip_prefix("0b") {
        parse_radix(d, 2)?
    } else if let Some(d) = v.strip_prefix("0x") {
        parse_radix(d, 16)?
    } else if v.starts_with('0') {
        parse_radix(&v, 8)?
    } else if v.contains(':') {
        let mut total: i128 = 0;
        let mut base: i128 = 1;
        for part in v.split(':').rev() {
            let d = parse_radix(part, 10)?;
            total = total
                .checked_add(d.checked_mul(base).ok_or_else(bad)?)
                .ok_or_else(bad)?;
            base = base.checked_mul(60).ok_or_else(bad)?;
        }
        total
    } else {
        parse_radix(&v, 10)?
    };
    let val = sign * mag;
    match i64::try_from(val) {
        Ok(i) => Ok(YamlNode::Int(i)),
        // DEVIATION: Python ints are unbounded; an integer outside i64 becomes a float here
        // (only absurd config values are affected; NOTES/B-config.md).
        Err(_) => Ok(YamlNode::Float(val as f64)),
    }
}

/// `SafeConstructor.construct_yaml_float`.
fn construct_float(raw: &str) -> Result<YamlNode, YamlError> {
    let bad = || {
        YamlError(format!(
            "ValueError: could not convert string to float: {raw:?}"
        ))
    };
    let mut v: String = raw
        .chars()
        .filter(|c| *c != '_')
        .collect::<String>()
        .to_lowercase();
    let mut sign = 1.0_f64;
    if v.starts_with('-') {
        sign = -1.0;
    }
    if v.starts_with('-') || v.starts_with('+') {
        v.remove(0);
    }
    if v == ".inf" {
        return Ok(YamlNode::Float(sign * f64::INFINITY));
    }
    if v == ".nan" {
        return Ok(YamlNode::Float(f64::NAN));
    }
    if v.contains(':') {
        let mut total = 0.0_f64;
        let mut base = 1.0_f64;
        for part in v.split(':').rev() {
            let d: f64 = part.parse().map_err(|_| bad())?;
            total += d * base;
            base *= 60.0;
        }
        return Ok(YamlNode::Float(sign * total));
    }
    let f: f64 = v.parse().map_err(|_| bad())?;
    Ok(YamlNode::Float(sign * f))
}

/// `SafeConstructor.construct_yaml_bool`.
fn construct_bool(raw: &str) -> Result<YamlNode, YamlError> {
    match raw.to_lowercase().as_str() {
        "yes" | "true" | "on" => Ok(YamlNode::Bool(true)),
        "no" | "false" | "off" => Ok(YamlNode::Bool(false)),
        _ => Err(YamlError(format!("KeyError: {raw:?}"))),
    }
}

fn tag_full(tag: &yaml_rust2::parser::Tag) -> String {
    format!("{}{}", tag.handle, tag.suffix)
}

fn no_constructor(tag: &str) -> YamlError {
    YamlError(format!(
        "could not determine a constructor for the tag '{tag}'"
    ))
}

/// Resolve + construct one scalar like PyYAML `safe_load`.
fn construct_scalar(
    value: &str,
    style: yaml_rust2::scanner::TScalarStyle,
    tag: Option<&yaml_rust2::parser::Tag>,
) -> Result<YamlNode, YamlError> {
    use yaml_rust2::scanner::TScalarStyle;
    if let Some(t) = tag {
        let full = tag_full(t);
        if full == "!" {
            // PyYAML parser: `if (token.plain and tag is None) or tag == '!': implicit = (True, False)` —
            // the non-specific tag `!` resolves implicitly like a plain scalar, whatever the style
            // (`k: ! 1` and `k: ! "1"` are both int 1).
            return construct_scalar(value, yaml_rust2::scanner::TScalarStyle::Plain, None);
        }
        return match full.strip_prefix(YAML_TAG_PREFIX) {
            Some("str") => Ok(YamlNode::Str(value.to_string())),
            Some("int") => construct_int(value),
            Some("float") => construct_float(value),
            Some("bool") => construct_bool(value),
            Some("null") => Ok(YamlNode::Null),
            _ => Err(no_constructor(&full)),
        };
    }
    if style != TScalarStyle::Plain {
        return Ok(YamlNode::Str(value.to_string()));
    }
    // PyYAML resolver order: bool, float, int, merge, null, timestamp, value (the regexes are disjoint).
    if resolve::is_bool(value) {
        construct_bool(value)
    } else if resolve::is_float(value) {
        construct_float(value)
    } else if resolve::is_int(value) {
        construct_int(value)
    } else if resolve::is_null(value) {
        Ok(YamlNode::Null)
    } else if resolve::is_timestamp(value) {
        // DEVIATION: PyYAML builds a datetime.date/datetime here; kept as the plain string (only the
        // `{val!r}` text of a config error and the type check of a str key differ; NOTES/B-config.md).
        Ok(YamlNode::Str(value.to_string()))
    } else if value == "=" {
        // PyYAML resolves a plain `=` to tag:yaml.org,2002:value, which safe_load cannot construct.
        Err(no_constructor("tag:yaml.org,2002:value"))
    } else {
        // `<<` outside a key position is a merge tag PyYAML cannot construct either.
        if value == "<<" {
            return Err(no_constructor("tag:yaml.org,2002:merge"));
        }
        Ok(YamlNode::Str(value.to_string()))
    }
}

struct Builder {
    events: Vec<YamlEvent>,
    pos: usize,
    anchors: std::collections::HashMap<usize, YamlNode>,
}

impl Builder {
    fn next(&mut self) -> Result<YamlEvent, YamlError> {
        let ev = self
            .events
            .get(self.pos)
            .cloned()
            .ok_or_else(|| YamlError("unexpected end of events".into()))?;
        self.pos += 1;
        Ok(ev)
    }
    fn peek(&self) -> Option<&YamlEvent> {
        self.events.get(self.pos)
    }

    fn remember(&mut self, anchor: usize, node: &YamlNode) {
        if anchor > 0 {
            self.anchors.insert(anchor, node.clone());
        }
    }

    fn node(&mut self) -> Result<YamlNode, YamlError> {
        use yaml_rust2::parser::Event;
        match self.next()? {
            Event::Scalar(v, style, anchor, tag) => {
                let n = construct_scalar(&v, style, tag.as_ref())?;
                self.remember(anchor, &n);
                Ok(n)
            }
            Event::Alias(id) => self
                .anchors
                .get(&id)
                .cloned()
                .ok_or_else(|| YamlError(format!("found undefined alias {id}"))),
            Event::SequenceStart(anchor, tag) => {
                if let Some(t) = &tag {
                    let full = tag_full(t);
                    if full != "!" && full != format!("{YAML_TAG_PREFIX}seq") {
                        return Err(no_constructor(&full));
                    }
                }
                let mut items = Vec::new();
                loop {
                    if matches!(self.peek(), Some(Event::SequenceEnd)) {
                        self.pos += 1;
                        break;
                    }
                    items.push(self.node()?);
                }
                let n = YamlNode::Seq(items);
                self.remember(anchor, &n);
                Ok(n)
            }
            Event::MappingStart(anchor, tag) => {
                if let Some(t) = &tag {
                    let full = tag_full(t);
                    if full != "!" && full != format!("{YAML_TAG_PREFIX}map") {
                        return Err(no_constructor(&full));
                    }
                }
                let mut merged: Vec<(YamlNode, YamlNode)> = Vec::new();
                let mut explicit: Vec<(YamlNode, YamlNode)> = Vec::new();
                loop {
                    if matches!(self.peek(), Some(Event::MappingEnd)) {
                        self.pos += 1;
                        break;
                    }
                    // key position: plain `<<` = merge key, plain `=` = the str "=" (flatten_mapping)
                    let special = match self.peek() {
                        Some(Event::Scalar(
                            v,
                            yaml_rust2::scanner::TScalarStyle::Plain,
                            _,
                            None,
                        )) => {
                            if v == "<<" {
                                Some(true)
                            } else if v == "=" {
                                Some(false)
                            } else {
                                None
                            }
                        }
                        _ => None,
                    };
                    match special {
                        Some(true) => {
                            self.pos += 1;
                            let val = self.node()?;
                            match val {
                                YamlNode::Map(p) => merged.extend(p),
                                YamlNode::Seq(subs) => {
                                    let mut sub_pairs = Vec::new();
                                    for s in subs {
                                        match s {
                                            YamlNode::Map(p) => sub_pairs.push(p),
                                            _ => {
                                                return Err(YamlError(
                                                    "while constructing a mapping: expected a mapping for merging".into(),
                                                ))
                                            }
                                        }
                                    }
                                    sub_pairs.reverse();
                                    for p in sub_pairs {
                                        merged.extend(p);
                                    }
                                }
                                _ => {
                                    return Err(YamlError(
                                        "while constructing a mapping: expected a mapping or list of mappings for merging"
                                            .into(),
                                    ))
                                }
                            }
                        }
                        Some(false) => {
                            self.pos += 1;
                            let val = self.node()?;
                            explicit.push((YamlNode::Str("=".into()), val));
                        }
                        None => {
                            let key = self.node()?;
                            if key.is_unhashable() {
                                return Err(YamlError(
                                    "while constructing a mapping: found unhashable key".into(),
                                ));
                            }
                            let val = self.node()?;
                            explicit.push((key, val));
                        }
                    }
                }
                merged.extend(explicit);
                let n = YamlNode::Map(py_dict_from_pairs(merged));
                self.remember(anchor, &n);
                Ok(n)
            }
            other => Err(YamlError(format!("unexpected event {other:?}"))),
        }
    }
}

/// `yaml.safe_load(text) or {}`-ready parse: empty document -> `YamlNode::Null`.
pub fn parse_yaml_py(text: &str) -> Result<YamlNode, YamlError> {
    use yaml_rust2::parser::{Event, Parser};
    // PyYAML Reader.check_printable (ReaderError, a YAMLError)
    if let Some(c) = text.chars().find(|&c| {
        !matches!(c, '\u{9}' | '\u{A}' | '\u{D}' | '\u{20}'..='\u{7E}' | '\u{85}' | '\u{A0}'..='\u{D7FF}' | '\u{E000}'..='\u{FFFD}')
            && (c as u32) < 0x10000
    }) {
        return Err(YamlError(format!("unacceptable character #x{:04x}: special characters are not allowed", c as u32)));
    }
    // PyYAML's scanner skips a BOM at the start of the stream.
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let mut sink = EventSink { events: Vec::new() };
    let mut parser = Parser::new_from_str(text);
    parser
        .load(&mut sink, true)
        .map_err(|e| YamlError(e.to_string()))?;
    let docs = sink
        .events
        .iter()
        .filter(|e| matches!(e, Event::DocumentStart))
        .count();
    if docs > 1 {
        // PyYAML ComposerError
        return Err(YamlError("expected a single document in the stream".into()));
    }
    let Some(start) = sink
        .events
        .iter()
        .position(|e| matches!(e, Event::DocumentStart))
    else {
        return Ok(YamlNode::Null);
    };
    let mut b = Builder {
        events: sink.events,
        pos: start + 1,
        anchors: std::collections::HashMap::new(),
    };
    b.node()
}

/// Read a file and parse it with [`parse_yaml_py`]. I/O errors are returned as `io::Error`
/// (invalid UTF-8 = `InvalidData`, Python's UnicodeDecodeError).
pub fn read_yaml_file(path: &Path) -> Result<Result<YamlNode, YamlError>, std::io::Error> {
    let bytes = std::fs::read(path)?;
    let text = String::from_utf8(bytes)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    Ok(parse_yaml_py(&text))
}

/// Python `repr()` of an `OSError` raised by `open()`/`read()` (`PermissionError(13, 'Permission denied')`).
pub fn py_os_error_repr(e: &std::io::Error) -> String {
    if e.kind() == std::io::ErrorKind::InvalidData {
        return format!("UnicodeDecodeError('utf-8', {e})");
    }
    let Some(code) = e.raw_os_error() else {
        return format!("OSError({})", crate::pyfmt::repr_str(&e.to_string()));
    };
    let name = match code {
        2 => "FileNotFoundError",
        13 | 1 => "PermissionError",
        21 => "IsADirectoryError",
        20 => "NotADirectoryError",
        _ => "OSError",
    };
    let full = e.to_string();
    let msg = match full.rfind(" (os error ") {
        Some(i) => full[..i].to_string(),
        None => full,
    };
    format!("{name}({code}, {})", crate::pyfmt::repr_str(&msg))
}

/// Schema type of one key (config.py:264-365).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaType {
    Float,
    Int,
    Bool,
    Str,
}

use SchemaType::{Bool as B, Float as F, Int as I, Str as S};

static SCHEMA: &[(&str, &[(&str, SchemaType)])] = &[
    (
        "thresholds",
        &[
            ("midline_bps", F),
            ("upper_bps", F),
            ("lower_bps", F),
            ("midline_window_h", F),
            ("midline_refresh_min", F),
            ("dual_track", B),
            ("close_bps", F),
            ("band_k", F),
            ("band_window_h", F),
            ("band_min_bps", F),
            ("band_max_bps", F),
            ("no_loss_exit", B),
            ("exit_min_edge_bps", F),
            ("take_profit_bps", F),
            ("take_profit_margin_bps", F),
        ],
    ),
    (
        "entropy",
        &[
            ("dex", S),
            ("ws_url", S),
            ("fee_guard", S),
            ("taker_fee_bps", F),
            ("maker_fee_bps", F),
            ("max_position_usd", F),
            ("max_orders_per_min", I),
        ],
    ),
    (
        "hedge",
        &[
            ("taker_fee_bps", F),
            ("maker_fee_bps", F),
            ("max_position_usd", F),
            ("max_orders_per_min", I),
            ("var_ws_port", I),
            ("var_rest_port", I),
            ("var_cmd_port", I),
            ("var_size_decimals", I),
            ("var_max_slippage", F),
        ],
    ),
    (
        "sizing",
        &[
            ("take_fraction", F),
            ("max_order_notional_usd", F),
            ("min_order_notional_usd", F),
            ("dynamic", B),
            ("weights_file", S),
            ("order_margin_frac", F),
            ("order_cap_frac", F),
            ("edge_scale_full_bps", F),
            ("edge_scale_min_frac", F),
        ],
    ),
    ("inventory", &[("scale_bps", F), ("floor_frac", F)]),
    (
        "execution",
        &[
            ("premium_persist_sec", F),
            ("cooldown_sec", F),
            ("settle_timeout_sec", F),
            ("leg_slippage_bps", F),
            ("hedge_slippage_bps", F),
            ("hedge_leg_slippage_bps", F),
            ("net_tolerance_base", F),
            ("max_consecutive_errors", I),
            ("rate_limit_pause_sec", F),
            ("staleness_sec", F),
            ("entropy_data_gap_sec", F),
            ("hedge_data_gap_sec", F),
            ("data_lag_sec", F),
            ("open_pause_misses", I),
            ("open_pause_miss_window_sec", F),
            ("open_pause_range_bps", F),
            ("open_pause_range_sec", F),
            ("open_pause_sec", F),
            ("reconcile_sec", F),
            ("venue_probe_sec", F),
            ("http_keepalive_sec", F),
            ("leverage", I),
            ("max_one_leg_events", I),
            ("hedge_quiet_sec", F),
            ("chase_attempts", I),
            ("chase_giveback_bps", F),
            ("oneleg_wait_sec", F),
            ("oneleg_retry_sec", F),
            ("oneleg_open_edge_bps", F),
            ("oneleg_abort_bps", F),
            ("hedge_open_edge_bound", B),
            ("no_loss_unwind", B),
            ("batch_legs", B),
            ("no_open_windows_et", S),
            ("no_trade_windows_et", S),
            ("io_momentum_sec", F),
            ("io_momentum_bps", F),
            ("use_bbo", B),
            ("midline_refresh_sec", F),
            ("midline_window_hours", F),
            ("midline_min_change_bps", F),
            ("midline_alert_bps", F),
            ("halt_resume_sec", F),
            ("entropy_first", B),
            ("net_trade_tolerance_usd", F),
        ],
    ),
    ("recorder", &[("enabled", B), ("csv", S)]),
    (
        "logging",
        &[
            ("level", S),
            ("status_interval_sec", F),
            ("trades_csv", S),
            ("dashboard", B),
            ("file", S),
        ],
    ),
    (
        "single_leg",
        &[
            ("enabled", B),
            ("entry_bps", F),
            ("exit_bps", F),
            ("stop_bps", F),
            ("time_stop_sec", F),
            ("max_inventory_usd", F),
            ("clip_usd", F),
        ],
    ),
    (
        "lead_lag",
        &[
            ("enabled", B),
            ("leader_mode", S),
            ("price_source", S),
            ("stats_window_sec", F),
            ("basis_window_sec", F),
            ("grid_ms", I),
            ("max_lag_sec", F),
            ("stats_refresh_sec", F),
            ("min_grid_samples", I),
            ("min_basis_samples", I),
            ("require_empirical_edge", B),
            ("min_llr", F),
            ("min_lead_corr", F),
            ("min_impulse_samples", I),
            ("min_follow_beta", F),
            ("min_hit_rate", F),
            ("prior_beta", F),
            ("beta_cap", F),
            ("empirical_horizon_sec", F),
            ("empirical_max_events", I),
            ("impulse_window_sec", F),
            ("min_impulse_bps", F),
            ("min_impulse_zscore", F),
            ("vol_floor_bps", F),
            ("signal_persist_sec", F),
            ("max_leader_retrace_frac", F),
            ("min_disloc_bps", F),
            ("max_follower_caught_frac", F),
            ("min_net_edge_bps", F),
            ("latency_slip_buffer_bps", F),
            ("entropy_order_latency_ms", F),
            ("hedge_order_latency_ms", F),
            ("entropy_feed_age_prior_ms", F),
            ("hedge_feed_age_prior_ms", F),
            ("min_feed_age_samples", I),
            ("max_leader_ex_age_ms", F),
            ("max_follower_ex_age_ms", F),
            ("entry_slippage_bps", F),
            ("max_follower_spread_bps", F),
            ("max_leader_spread_bps", F),
            ("max_volatility_bps", F),
            ("max_position_usd", F),
            ("max_order_notional_usd", F),
            ("min_hold_sec", F),
            ("max_hold_sec", F),
            ("adaptive_timeout_mult", F),
            ("take_fraction", F),
            ("take_profit_bps", F),
            ("tp_capture_frac", F),
            ("min_tp_bps", F),
            ("converge_exit_bps", F),
            ("trailing_activate_bps", F),
            ("trailing_drawdown_bps", F),
            ("leader_reversal_stop_bps", F),
            ("leader_retrace_stop_bps", F),
            ("disloc_vanish_bps", F),
            ("adverse_stop_bps", F),
            ("exit_slippage_bps", F),
            ("stop_slippage_bps", F),
            ("max_exit_slippage_bps", F),
            ("exit_retry_sec", F),
            ("max_exit_retries", I),
            ("leader_stale_exit_sec", F),
            ("post_trade_cooldown_sec", F),
            ("post_loss_cooldown_sec", F),
            ("max_consecutive_losses", I),
            ("loss_cooldown_sec", F),
            ("daily_loss_stop_usd", F),
            ("flatten_on_shutdown", B),
        ],
    ),
    (
        "risk",
        &[
            ("enabled", B),
            ("min_open_distance", F),
            ("reserve_usd", F),
            ("hedge_reserve_usd", F),
            ("topup_distance", F),
            ("topup_target_distance", F),
            ("hard_distance", F),
            ("auto_topup", B),
            ("auto_reduce", B),
            ("reduce_frac", F),
            ("topup_cooldown_sec", F),
            ("reduce_block_sec", F),
            ("stale_sec", F),
            ("gate_fail_closed", B),
        ],
    ),
];

/// `_SCHEMA` as `(section, [(key, type)])`, in config.py order.
pub fn schema() -> &'static [(&'static str, &'static [(&'static str, SchemaType)])] {
    SCHEMA
}

/// `', '.join(sorted(names))` (code-point order == UTF-8 byte order).
fn sorted_join<'a>(names: impl Iterator<Item = &'a str>) -> String {
    let mut v: Vec<&str> = names.collect();
    v.sort_unstable();
    v.join(", ")
}

/// `_validate(node, schema, path="")` (config.py:372-394): recursive, first error wins, file order.
pub fn validate(root: &YamlNode) -> Result<(), ConfigError> {
    let Some(pairs) = root.as_map() else {
        return Err(ConfigError("'<root>' must be a mapping".into()));
    };
    for (key, val) in pairs {
        let here = key.py_str();
        let section = match key {
            YamlNode::Str(k) => SCHEMA.iter().find(|(name, _)| name == k),
            _ => None,
        };
        let Some((_, keys)) = section else {
            return Err(ConfigError(format!(
                "unknown config key '{here}' (valid: {})",
                sorted_join(SCHEMA.iter().map(|(n, _)| *n))
            )));
        };
        let Some(sec_pairs) = val.as_map() else {
            return Err(ConfigError(format!("'{here}' must be a mapping")));
        };
        for (k2, v2) in sec_pairs {
            let here2 = format!("{here}.{}", k2.py_str());
            let want = match k2 {
                YamlNode::Str(k) => keys.iter().find(|(n, _)| n == k).map(|(_, t)| *t),
                _ => None,
            };
            let Some(want) = want else {
                return Err(ConfigError(format!(
                    "unknown config key '{here2}' (valid: {})",
                    sorted_join(keys.iter().map(|(n, _)| *n))
                )));
            };
            let ok = match want {
                SchemaType::Float => matches!(v2, YamlNode::Int(_) | YamlNode::Float(_)),
                SchemaType::Int => matches!(v2, YamlNode::Int(_)),
                SchemaType::Bool => matches!(v2, YamlNode::Bool(_)),
                // YAML 1.1 parses unquoted `off` as `Bool(false)`; accept it for `entropy.fee_guard`.
                SchemaType::Str => {
                    matches!(v2, YamlNode::Str(_))
                        || (here2 == "entropy.fee_guard" && matches!(v2, YamlNode::Bool(false)))
                }
            };
            if !ok {
                let what = match want {
                    SchemaType::Float => "must be a number",
                    SchemaType::Int => "must be an integer",
                    SchemaType::Bool => "must be true/false",
                    SchemaType::Str => "must be a string",
                };
                return Err(ConfigError(format!(
                    "'{here2}' {what}, got {}",
                    v2.py_repr()
                )));
            }
        }
    }
    Ok(())
}

// ------------------------------------------------------------------------------------------------
// load_config
// ------------------------------------------------------------------------------------------------

/// `_get(d, section, key, default)` (config.py:397-398) = `(d.get(section) or {}).get(key, default)`.
fn sect_get<'a>(raw: &'a YamlNode, section: &str, key: &str) -> Option<&'a YamlNode> {
    match raw.get(section) {
        Some(s) if s.truthy() => s.get(key),
        _ => None,
    }
}

fn other(e: String) -> LoadError {
    LoadError::Other(e)
}

/// `float(_get(raw, section, key, default))`.
fn get_f(raw: &YamlNode, section: &str, key: &str, default: f64) -> Result<f64, LoadError> {
    match sect_get(raw, section, key) {
        Some(n) => n.py_float().map_err(other),
        None => Ok(default),
    }
}

/// `int(_get(raw, section, key, default))`.
fn get_i(raw: &YamlNode, section: &str, key: &str, default: i64) -> Result<i64, LoadError> {
    match sect_get(raw, section, key) {
        Some(n) => n.py_int().map_err(other),
        None => Ok(default),
    }
}

/// `bool(_get(raw, section, key, default))`.
fn get_b(raw: &YamlNode, section: &str, key: &str, default: bool) -> bool {
    sect_get(raw, section, key).map_or(default, |n| n.truthy())
}

/// `str(_get(raw, section, key, default))` / as-is for validated str keys.
fn get_s(raw: &YamlNode, section: &str, key: &str, default: &str) -> String {
    sect_get(raw, section, key).map_or_else(|| default.to_string(), |n| n.py_str())
}

/// `load_dotenv(env_file, override=True)` (config.py:437), LIVE only. python-dotenv semantics: a missing
/// file is silently nothing; unparsable lines are skipped with a warning; values override the process env.
fn load_dotenv_override(path: &Path) -> Result<(), LoadError> {
    let iter = match dotenvy::from_path_iter(path) {
        Ok(it) => it,
        Err(e) if e.not_found() => return Ok(()),
        Err(dotenvy::Error::Io(e)) => return Err(LoadError::Other(py_os_error_repr(&e))),
        Err(e) => return Err(LoadError::Other(e.to_string())),
    };
    for item in iter {
        match item {
            // edition 2021: set_var is a safe fn; the process is still single-threaded here (before the runtime).
            Ok((k, v)) => std::env::set_var(k, v),
            Err(dotenvy::Error::LineParse(line, idx)) => {
                // DEVIATION: python-dotenv's own warning text/line numbering differs slightly.
                crate::logfmt::print_stderr(&format!(
                    "Python-dotenv could not parse statement starting at line {idx}: {line}"
                ));
            }
            Err(dotenvy::Error::Io(e)) => return Err(LoadError::Other(py_os_error_repr(&e))),
            Err(e) => return Err(LoadError::Other(e.to_string())),
        }
    }
    Ok(())
}

/// `load_config(config_file, env_file, *, symbol, hedge_venue)` (config.py:435-602), exact error order
/// (config.md §2.4 steps 1-16). `hard_cap_usd` stays 0.0 (set later by `limits::enforce`).
pub fn load_config(
    config_file: &Path,
    env: &EnvSource,
    symbol: &str,
    hedge_venue: &str,
) -> Result<Config, LoadError> {
    // 1. dotenv (LIVE only; SHADOW never opens .env)
    let live_env = match env {
        EnvSource::None => false,
        EnvSource::DotEnv { path } => {
            load_dotenv_override(path)?;
            true
        }
    };
    let es = |name: &str| -> Option<String> {
        if live_env {
            env_s(name)
        } else {
            None
        }
    };

    // 2. YAML
    let cfg_name = config_file.to_string_lossy().to_string();
    let parsed = match read_yaml_file(config_file) {
        Ok(r) => r,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(ConfigError(format!(
                "config file '{cfg_name}' not found \u{2014} copy config.example.yaml to config.yaml and edit it / \
                 未找到配置文件，请先复制 config.example.yaml 为 config.yaml 并修改"
            ))
            .into())
        }
        Err(e) => return Err(LoadError::Other(py_os_error_repr(&e))),
    };
    let raw = parsed.map_err(|e| LoadError::Other(e.to_string()))?;
    let raw = if raw.truthy() {
        raw
    } else {
        YamlNode::Map(Vec::new())
    };

    // 3. schema
    validate(&raw)?;

    // 4-5. CLI markets
    let symbol = symbol.trim().to_string();
    if symbol.is_empty() {
        return Err(ConfigError(
            "--symbol is required, e.g. --symbol ABC / 必须用 --symbol 指定交易品种".into(),
        )
        .into());
    }
    if !HEDGE_VENUES.contains(&hedge_venue) {
        let lst = format!(
            "[{}]",
            HEDGE_VENUES
                .iter()
                .map(|v| format!("'{v}'"))
                .collect::<Vec<_>>()
                .join(", ")
        );
        return Err(ConfigError(format!(
            "--hedge must be one of {lst}, got {} / --hedge 必须是 {lst} 之一",
            crate::pyfmt::repr_str(hedge_venue)
        ))
        .into());
    }

    // 6-7. thresholds
    let empty = YamlNode::Map(Vec::new());
    let thr = match raw.get("thresholds") {
        Some(t) if t.truthy() => t,
        _ => &empty,
    };
    let lead_lag_enabled = raw
        .get("lead_lag")
        .and_then(|s| s.get("enabled"))
        .is_some_and(|n| n.truthy());
    let single_leg_raw_enabled = raw
        .get("single_leg")
        .and_then(|s| s.get("enabled"))
        .is_some_and(|n| n.truthy());
    if lead_lag_enabled && single_leg_raw_enabled {
        return Err(ConfigError(
            "lead_lag.enabled and single_leg.enabled cannot both be true / 两种模式不能同时启用"
                .into(),
        )
        .into());
    }
    // The lead-lag strategy does not use the midline band, so its thresholds may be omitted.
    if !lead_lag_enabled {
        for k in ["midline_bps", "upper_bps", "lower_bps"] {
            if !thr.contains_key(k) {
                return Err(ConfigError(format!(
                    "'thresholds.{k}' is required \u{2014} derive it from recorded minute data / 必须填写，请用采集的分钟数据计算后填入"
                ))
                .into());
            }
        }
    }
    let thr_f = |k: &str| -> Result<f64, LoadError> {
        match thr.get(k) {
            Some(n) => n.py_float().map_err(other),
            None => Err(LoadError::Other(format!("KeyError: '{k}'"))),
        }
    };
    let thr_get_f = |k: &str, d: f64| -> Result<f64, LoadError> {
        match thr.get(k) {
            Some(n) => n.py_float().map_err(other),
            None => Ok(d),
        }
    };
    let thr_get_b = |k: &str, d: bool| -> bool { thr.get(k).map_or(d, |n| n.truthy()) };
    let (upper, lower) = if lead_lag_enabled {
        (thr_get_f("upper_bps", 30.0)?, thr_get_f("lower_bps", 30.0)?)
    } else {
        (thr_f("upper_bps")?, thr_f("lower_bps")?)
    };
    let band_k = match thr.get("band_k") {
        Some(n) if *n != YamlNode::Null => Some(n.py_float().map_err(other)?),
        _ => None,
    };
    let band_window_h = thr_get_f("band_window_h", 24.0)?;
    let band_min_bps = match thr.get("band_min_bps") {
        Some(n) if *n != YamlNode::Null => Some(n.py_float().map_err(other)?),
        _ => None,
    };
    let band_max_bps = thr_get_f("band_max_bps", 40.0)?;
    if let Some(bk) = band_k {
        // config.py:472-485: a rolling band that can never move is a typo, not a setting
        if bk <= 0.0 || band_window_h <= 0.0 {
            return Err(ConfigError(
                "'thresholds.band_k' and 'band_window_h' must be > 0 / 必须大于 0".into(),
            )
            .into());
        }
        if thr_get_f("midline_window_h", 0.0)? <= 0.0 {
            return Err(ConfigError(
                "'thresholds.band_k' needs midline_window_h > 0 (the rolling midline) / 滚动带宽需要 midline_window_h > 0".into(),
            )
            .into());
        }
        if thr_get_b("dual_track", false) {
            return Err(ConfigError("'thresholds.band_k' cannot be combined with dual_track / 滚动带宽不能与 dual_track 同用".into()).into());
        }
        if let Some(bmin) = band_min_bps {
            if bmin <= 0.0 {
                return Err(ConfigError(
                    "'thresholds.band_min_bps' must be > 0 / 必须大于 0".into(),
                )
                .into());
            }
            if band_max_bps < bmin {
                return Err(ConfigError(format!(
                    "'thresholds.band_max_bps' ({}) is below band_min_bps ({}) / band_max_bps 不能小于 band_min_bps",
                    crate::pyfmt::fmt_g(band_max_bps, 6),
                    crate::pyfmt::fmt_g(bmin, 6),
                ))
                .into());
            }
        } else if band_max_bps < crate::sizing::py_max(upper, lower) {
            return Err(ConfigError(format!(
                "'thresholds.band_max_bps' ({}) is below the configured band / band_max_bps 不能小于 upper_bps/lower_bps",
                crate::pyfmt::fmt_g(band_max_bps, 6)
            ))
            .into());
        }
    } else if band_min_bps.is_some() {
        return Err(ConfigError(
            "'thresholds.band_min_bps' requires thresholds.band_k / band_min_bps 需要启用 band_k".into(),
        )
        .into());
    }
    // PY-QUIRK: config.md §8.10 — NaN passes `upper <= 0` (comparison is False).
    if !lead_lag_enabled && (upper <= 0.0 || lower <= 0.0) {
        return Err(ConfigError(
            "thresholds.upper_bps and lower_bps must be > 0 (the round trip nets upper+lower bps after fees)".into(),
        )
        .into());
    }
    // config.py:490-498: the margin is checked only when take_profit_bps is set
    let take_profit_margin_bps = thr_get_f("take_profit_margin_bps", 1.0)?;
    if thr
        .get("take_profit_bps")
        .is_some_and(|n| *n != YamlNode::Null)
        && take_profit_margin_bps < 0.0
    {
        return Err(ConfigError("thresholds.take_profit_margin_bps must be >= 0".into()).into());
    }

    // 8. leverage
    let lev = get_i(&raw, "execution", "leverage", 3)?;
    if !(1..=10).contains(&lev) {
        return Err(ConfigError(
            "execution.leverage must be 1..10 \u{2014} both legs are isolated; the hedge does not stop a liquidation".into(),
        )
        .into());
    }
    // 9. take_fraction
    let take_fraction = get_f(&raw, "sizing", "take_fraction", 0.5)?;
    if !(0.0 < take_fraction && take_fraction <= 1.0) {
        return Err(ConfigError(
            "sizing.take_fraction must be in (0, 1] \u{2014} taking more than the profitable depth loses money on the tail / 必须在 (0, 1] 之间"
                .into(),
        )
        .into());
    }
    // 10. dex
    let entropy_dex = get_s(&raw, "entropy", "dex", "io");
    if entropy_dex != "io" && entropy_dex != "xyz" {
        return Err(ConfigError(
            "entropy.dex must be 'io' or 'xyz' \u{2014} only EntropyIO and Trade.xyz are supported as primary Hyperliquid dexes".into(),
        )
        .into());
    }

    let hl_ws_url = get_s(&raw, "entropy", "ws_url", HL_WS_URL);
    if !(hl_ws_url.starts_with("ws://") || hl_ws_url.starts_with("wss://")) {
        return Err(ConfigError(format!(
            "'entropy.ws_url' must start with ws:// or wss://, got {}",
            crate::pyfmt::repr_str(&hl_ws_url)
        ))
        .into());
    }
    let fee_guard = match raw.get("entropy").and_then(|s| s.get("fee_guard")) {
        None | Some(YamlNode::Null) => FeeGuardMode::Auto,
        // YAML 1.1 resolves unquoted `off` to Bool(false)
        Some(YamlNode::Bool(false)) => FeeGuardMode::Off,
        Some(node) => {
            let s = node.py_str();
            FeeGuardMode::parse(&s).ok_or_else(|| {
                ConfigError(format!(
                    "'entropy.fee_guard' must be 'auto', 'block', 'warn', or 'off', got {}",
                    crate::pyfmt::repr_str(&s)
                ))
            })?
        }
    };

    // 11. Entropy venue
    let entropy_hl_creds = HlCreds {
        private_key: es("HL_PRIVATE_KEY"),
        account_address: es("HL_ACCOUNT_ADDRESS"),
    };
    // Label: "ENTROPY" for io (backward compat), uppercase dex name for others
    let entropy_label = if entropy_dex == "io" {
        "ENTROPY".to_string()
    } else {
        entropy_dex.to_uppercase()
    };
    let entropy = VenueConf {
        key: "entropy".into(),
        kind: ConfVenueKind::Hl,
        label: entropy_label,
        symbol: symbol.clone(),
        fee_bps: get_f(&raw, "entropy", "taker_fee_bps", 0.9)?,
        maker_fee_bps: get_f(&raw, "entropy", "maker_fee_bps", 0.0)?,
        cap_usd: get_f(&raw, "entropy", "max_position_usd", 1000.0)?,
        orders_per_min: get_i(&raw, "entropy", "max_orders_per_min", 120)?,
        hl_dex: entropy_dex,
        hl_creds: Some(entropy_hl_creds),
        lighter_profile: None,
        lighter_creds: None,
        var_wallet: None,
        var_ws_port: 8776,
        var_rest_port: 8777,
        var_cmd_port: 8778,
        var_size_decimals: 2,
        var_max_slippage: 0.001,
    };

    // 12-13. hedge venue
    let hedge = match hedge_venue {
        "tradexyz" => {
            // DEVIATION: dual-HL (tradexyz hedge) is not ported (share_nonces_with, include_core_equity,
            // shadow identity injection). Refuse it cleanly here rather than causing nonce collisions
            // or double-counted margin in LIVE/SHADOW modes. The target use case is <hl_dex> <-> lighter.
            return Err(ConfigError(
                "--hedge tradexyz (dual Hyperliquid) is not yet supported \u{2014} \
                 share_nonces_with, shared margin accounting, and shadow identity injection are not ported. \
                 Use --hedge lighter or --hedge lighter-rh for cross-venue arbitrage.".into()
            ).into());
        }
        "variational" => VenueConf {
            key: "hedge".into(),
            kind: ConfVenueKind::Variational,
            label: "VAR".into(),
            symbol: var_symbol_alias(&symbol),
            fee_bps: get_f(&raw, "hedge", "taker_fee_bps", 0.0)?,
            maker_fee_bps: get_f(&raw, "hedge", "maker_fee_bps", 0.0)?,
            cap_usd: get_f(&raw, "hedge", "max_position_usd", 1000.0)?,
            orders_per_min: get_i(&raw, "hedge", "max_orders_per_min", 30)?,
            hl_dex: String::new(),
            hl_creds: None,
            lighter_profile: None,
            lighter_creds: None,
            var_wallet: es("VAR_WALLET"),
            var_ws_port: get_i(&raw, "hedge", "var_ws_port", 8776)?,
            var_rest_port: get_i(&raw, "hedge", "var_rest_port", 8777)?,
            var_cmd_port: get_i(&raw, "hedge", "var_cmd_port", 8778)?,
            var_size_decimals: get_i(&raw, "hedge", "var_size_decimals", 2)?,
            var_max_slippage: get_f(&raw, "hedge", "var_max_slippage", 0.001)?,
        },
        _ => {
            let fee_bps = get_f(&raw, "hedge", "taker_fee_bps", 0.0)?;
            let cap_usd = get_f(&raw, "hedge", "max_position_usd", 1000.0)?;
            let orders_per_min = get_i(&raw, "hedge", "max_orders_per_min", 30)?;
            let profile = lighter_profile(hedge_venue).ok_or_else(|| {
                LoadError::Other(format!("KeyError: {}", crate::pyfmt::repr_str(hedge_venue)))
            })?;
            let creds = if live_env {
                lighter_creds_from_env(&symbol)?
            } else {
                LighterCreds::default()
            };
            VenueConf {
                key: "hedge".into(),
                kind: ConfVenueKind::Lighter,
                label: if hedge_venue == "lighter" {
                    "LIGHTER".into()
                } else {
                    "RH".into()
                },
                symbol: lighter_symbol_alias(&symbol),
                fee_bps,
                maker_fee_bps: get_f(&raw, "hedge", "maker_fee_bps", 0.0)?,
                cap_usd,
                orders_per_min,
                hl_dex: String::new(),
                hl_creds: None,
                lighter_profile: Some(profile),
                lighter_creds: Some(creds),
                var_wallet: None,
                var_ws_port: 8776,
                var_rest_port: 8777,
                var_cmd_port: 8778,
                var_size_decimals: 2,
                var_max_slippage: 0.001,
            }
        }
    };

    // 14. Config(...) keyword arguments, evaluated left to right (config.py:533-602)
    let midline = if lead_lag_enabled {
        thr_get_f("midline_bps", 0.0)?
    } else {
        thr_f("midline_bps")?
    };
    let close_bps = match thr.get("close_bps") {
        // PY-QUIRK: config.md §8.9 — `close_bps: null` never reaches here (the validator rejects it).
        Some(n) if *n != YamlNode::Null => Some(n.py_float().map_err(other)?),
        _ => None,
    };
    let midline_window_h = thr_get_f("midline_window_h", 0.0)?;
    let midline_refresh_min = thr_get_f("midline_refresh_min", 15.0)?;
    let dual_track = thr_get_b("dual_track", false);
    let no_loss_exit = thr_get_b("no_loss_exit", false);
    let exit_min_edge_bps = thr_get_f("exit_min_edge_bps", 0.5)?;
    let take_profit_bps = thr_get_f("take_profit_bps", 0.0)?;

    let cfg = Config {
        symbol: symbol.clone(),
        hedge_venue: hedge_venue.to_string(),
        entropy,
        hedge,
        midline_bps: midline,
        upper_bps: upper,
        lower_bps: lower,
        midline_window_h,
        midline_refresh_min,
        dual_track,
        midline_sell_bps: midline,
        // PY-QUIRK: config.md §8.11 — `-float(midline)` gives -0.0 for midline 0.
        midline_buy_bps: -midline,
        close_bps,
        band_k,
        band_window_h,
        band_min_bps,
        band_max_bps,
        take_fraction,
        max_order_notional: get_f(&raw, "sizing", "max_order_notional_usd", 500.0)?,
        min_order_notional: get_f(&raw, "sizing", "min_order_notional_usd", 10.0)?,
        inventory_scale_bps: get_f(&raw, "inventory", "scale_bps", 10.0)?,
        inventory_floor_frac: get_f(&raw, "inventory", "floor_frac", 0.5)?,
        premium_persist_sec: get_f(&raw, "execution", "premium_persist_sec", 0.3)?,
        cooldown_sec: get_f(&raw, "execution", "cooldown_sec", 0.0)?,
        settle_timeout_sec: get_f(&raw, "execution", "settle_timeout_sec", 5.0)?,
        leg_slippage_bps: get_f(&raw, "execution", "leg_slippage_bps", 2.0)?,
        hedge_slippage_bps: get_f(&raw, "execution", "hedge_slippage_bps", 10.0)?,
        hedge_leg_slippage_bps: get_f(&raw, "execution", "hedge_leg_slippage_bps", -1.0)?,
        net_tolerance_base: get_f(&raw, "execution", "net_tolerance_base", 0.001)?,
        max_consecutive_errors: get_i(&raw, "execution", "max_consecutive_errors", 3)?,
        rate_limit_pause_sec: get_f(&raw, "execution", "rate_limit_pause_sec", 10.0)?,
        staleness_sec: get_f(&raw, "execution", "staleness_sec", 10.0)?,
        entropy_data_gap_sec: get_f(&raw, "execution", "entropy_data_gap_sec", 0.0)?,
        hedge_data_gap_sec: get_f(&raw, "execution", "hedge_data_gap_sec", 0.0)?,
        data_lag_sec: get_f(&raw, "execution", "data_lag_sec", 0.0)?,
        open_pause_misses: get_i(&raw, "execution", "open_pause_misses", 0)?,
        open_pause_miss_window_sec: get_f(&raw, "execution", "open_pause_miss_window_sec", 300.0)?,
        open_pause_range_bps: get_f(&raw, "execution", "open_pause_range_bps", 0.0)?,
        open_pause_range_sec: get_f(&raw, "execution", "open_pause_range_sec", 60.0)?,
        open_pause_sec: get_f(&raw, "execution", "open_pause_sec", 300.0)?,
        reconcile_sec: get_f(&raw, "execution", "reconcile_sec", 15.0)?,
        venue_probe_sec: get_f(&raw, "execution", "venue_probe_sec", 30.0)?,
        http_keepalive_sec: get_f(&raw, "execution", "http_keepalive_sec", 10.0)?,
        leverage: lev,
        max_one_leg_events: get_i(&raw, "execution", "max_one_leg_events", 3)?,
        hedge_quiet_sec: get_f(&raw, "execution", "hedge_quiet_sec", 0.3)?,
        chase_attempts: get_i(&raw, "execution", "chase_attempts", 2)?,
        chase_giveback_bps: get_f(&raw, "execution", "chase_giveback_bps", 1.0)?,
        oneleg_wait_sec: get_f(&raw, "execution", "oneleg_wait_sec", 0.0)?,
        oneleg_retry_sec: get_f(&raw, "execution", "oneleg_retry_sec", 2.0)?,
        oneleg_open_edge_bps: get_f(&raw, "execution", "oneleg_open_edge_bps", 10.0)?,
        oneleg_abort_bps: get_f(&raw, "execution", "oneleg_abort_bps", 10.0)?,
        hedge_open_edge_bound: get_b(&raw, "execution", "hedge_open_edge_bound", false),
        no_loss_unwind: get_b(&raw, "execution", "no_loss_unwind", true),
        // PY-QUIRK: tests.md Q13 — batch_legs defaults to True, no_open_windows_et to the US open/close.
        batch_legs: get_b(&raw, "execution", "batch_legs", true),
        no_open_windows_et: get_s(
            &raw,
            "execution",
            "no_open_windows_et",
            "09:15-09:45,15:45-16:15",
        ),
        no_trade_windows_et: get_s(&raw, "execution", "no_trade_windows_et", ""),
        io_momentum_sec: get_f(&raw, "execution", "io_momentum_sec", 0.0)?,
        io_momentum_bps: get_f(&raw, "execution", "io_momentum_bps", 1.0)?,
        use_bbo: get_b(&raw, "execution", "use_bbo", true),
        midline_refresh_sec: get_f(&raw, "execution", "midline_refresh_sec", 0.0)?,
        midline_window_hours: get_f(&raw, "execution", "midline_window_hours", 6.0)?,
        midline_min_change_bps: get_f(&raw, "execution", "midline_min_change_bps", 1.0)?,
        midline_alert_bps: get_f(&raw, "execution", "midline_alert_bps", 5.0)?,
        halt_resume_sec: get_f(&raw, "execution", "halt_resume_sec", 0.0)?,
        entropy_first: get_b(&raw, "execution", "entropy_first", false),
        dynamic_caps: get_b(&raw, "sizing", "dynamic", false),
        weights_file: get_s(&raw, "sizing", "weights_file", "weights.yaml"),
        order_margin_frac: get_f(&raw, "sizing", "order_margin_frac", 0.0)?,
        order_cap_frac: get_f(&raw, "sizing", "order_cap_frac", 0.0)?,
        edge_scale_full_bps: get_f(&raw, "sizing", "edge_scale_full_bps", 0.0)?,
        edge_scale_min_frac: get_f(&raw, "sizing", "edge_scale_min_frac", 0.3)?,
        net_trade_tolerance_usd: get_f(&raw, "execution", "net_trade_tolerance_usd", 0.0)?,
        recorder_enabled: get_b(&raw, "recorder", "enabled", true),
        recorder_csv: get_s(&raw, "recorder", "csv", "logs/minutes.csv"),
        log_level: get_s(&raw, "logging", "level", "INFO").to_uppercase(),
        status_interval_sec: get_f(&raw, "logging", "status_interval_sec", 30.0)?,
        trades_csv: get_s(&raw, "logging", "trades_csv", "logs/trades.csv"),
        dashboard: get_b(&raw, "logging", "dashboard", true),
        log_file: get_s(&raw, "logging", "file", "logs/engine.log"),
        // 15-16. risk before single_leg (keyword order)
        risk: risk_conf(raw.get("risk"))?,
        single_leg: single_leg_conf(raw.get("single_leg"))?,
        lead_lag: lead_lag_conf(raw.get("lead_lag"))?,
        no_loss_exit,
        exit_min_edge_bps,
        take_profit_bps,
        take_profit_margin_bps,
        hard_cap_usd: 0.0,
        hl_api_url: HL_API_URL.to_string(),
        hl_ws_url,
        fee_guard,
    };
    Ok(cfg)
}

/// `_env_s(name)` (config.py:403-405): None if unset or "", else stripped (whitespace-only -> "").
/// Reads the process env after the dotenv overlay (LIVE only; SHADOW never calls it).
pub fn env_s(name: &str) -> Option<String> {
    match std::env::var_os(name) {
        None => None,
        Some(v) if v.is_empty() => None,
        Some(v) => Some(v.to_string_lossy().trim().to_string()),
    }
}

/// `_env_i(name)` (config.py:408-410): None if unset or "", else Python `int(v)`; a bad value is a
/// traceback/exit 1 in Python -> `Err(LoadError::Other)`.
pub fn env_i(name: &str) -> Result<Option<i64>, LoadError> {
    match std::env::var_os(name) {
        None => Ok(None),
        Some(v) if v.is_empty() => Ok(None),
        Some(v) => {
            let s = v.to_string_lossy().to_string();
            crate::pyfmt::py_int_parse(&s).map(Some).ok_or_else(|| {
                LoadError::Other(format!(
                    "ValueError: invalid literal for int() with base 10: {}",
                    crate::pyfmt::repr_str(&s)
                ))
            })
        }
    }
}

/// Python `str.isdigit()` approximation: non-empty, every char numeric. ASCII digits pass exactly like
/// Python; non-ASCII numerics pass here and then fail `int()` (Python accepts Unicode decimal digits).
fn py_isdigit(s: &str) -> bool {
    !s.is_empty()
        && s.chars()
            .all(|c| c.is_ascii_digit() || (!c.is_ascii() && c.is_numeric()))
}

/// `_lighter_creds(symbol)` (config.py:413-430): `LIGHTER_KEY_<SYM>` = `<idx>:<key>` wins, else the
/// generic vars. `LIGHTER_ACCOUNT_INDEX` is always read.
pub fn lighter_creds_from_env(symbol: &str) -> Result<LighterCreds, LoadError> {
    let var = format!("LIGHTER_KEY_{}", symbol.to_uppercase());
    let per = env_s(&var);
    if let Some(per) = per.filter(|p| !p.is_empty()) {
        let (idx, key) = match per.find(':') {
            Some(i) => (&per[..i], &per[i + 1..]),
            None => (per.as_str(), ""),
        };
        if !py_isdigit(idx.trim()) || key.trim().is_empty() {
            return Err(
                ConfigError(format!("{var} must be '<api_key_index>:<api_private_key>'")).into(),
            );
        }
        let account_index = env_i("LIGHTER_ACCOUNT_INDEX")?;
        let api_key_index = crate::pyfmt::py_int_parse(idx).ok_or_else(|| {
            LoadError::Other(format!(
                "ValueError: invalid literal for int() with base 10: {}",
                crate::pyfmt::repr_str(idx)
            ))
        })?;
        return Ok(LighterCreds {
            account_index,
            api_key_index: Some(api_key_index),
            api_private_key: Some(key.trim().to_string()),
        });
    }
    Ok(LighterCreds {
        account_index: env_i("LIGHTER_ACCOUNT_INDEX")?,
        api_key_index: env_i("LIGHTER_API_KEY_INDEX")?,
        api_private_key: env_s("LIGHTER_API_PRIVATE_KEY"),
    })
}

/// Items of a `raw.get(section) or {}` section.
fn section_items(
    section: Option<&YamlNode>,
    name: &str,
) -> Result<Vec<(String, YamlNode)>, ConfigError> {
    let Some(sec) = section.filter(|s| s.truthy()) else {
        return Ok(Vec::new());
    };
    let Some(pairs) = sec.as_map() else {
        return Err(ConfigError(format!(
            "AttributeError: '{}' object has no attribute 'items'",
            sec.py_type_name()
        )));
    };
    let mut out = Vec::with_capacity(pairs.len());
    for (k, v) in pairs {
        match k {
            YamlNode::Str(s) => out.push((s.clone(), v.clone())),
            other => {
                return Err(ConfigError(format!(
                    "TypeError: {name}.__init__() keywords must be strings, got {}",
                    other.py_repr()
                )))
            }
        }
    }
    Ok(out)
}

fn coerce_f(name: &str, v: &YamlNode) -> Result<f64, ConfigError> {
    v.py_float()
        .map_err(|e| ConfigError(format!("{name}: {e}")))
}

/// `_risk_conf(r)` (config.py:618-628): coercion by default type + the three validation rules
/// (always run, even with no section).
pub fn risk_conf(section: Option<&YamlNode>) -> Result<RiskConf, ConfigError> {
    let mut rc = RiskConf::default();
    for (k, v) in section_items(section, "RiskConf")? {
        match k.as_str() {
            "enabled" => rc.enabled = v.truthy(),
            "min_open_distance" => rc.min_open_distance = coerce_f(&k, &v)?,
            "reserve_usd" => rc.reserve_usd = coerce_f(&k, &v)?,
            "hedge_reserve_usd" => rc.hedge_reserve_usd = coerce_f(&k, &v)?,
            "topup_distance" => rc.topup_distance = coerce_f(&k, &v)?,
            "topup_target_distance" => rc.topup_target_distance = coerce_f(&k, &v)?,
            "hard_distance" => rc.hard_distance = coerce_f(&k, &v)?,
            "auto_topup" => rc.auto_topup = v.truthy(),
            "auto_reduce" => rc.auto_reduce = v.truthy(),
            "reduce_frac" => rc.reduce_frac = coerce_f(&k, &v)?,
            "topup_cooldown_sec" => rc.topup_cooldown_sec = coerce_f(&k, &v)?,
            "reduce_block_sec" => rc.reduce_block_sec = coerce_f(&k, &v)?,
            "stale_sec" => rc.stale_sec = coerce_f(&k, &v)?,
            "gate_fail_closed" => rc.gate_fail_closed = v.truthy(),
            _ => {
                // Python: TypeError (unreachable after `_validate`)
                return Err(ConfigError(format!(
                    "RiskConf.__init__() got an unexpected keyword argument '{k}'"
                )));
            }
        }
    }
    if !(0.0 < rc.hard_distance
        && rc.hard_distance < rc.topup_distance
        && rc.topup_distance < rc.min_open_distance
        && rc.min_open_distance < 1.0)
    {
        return Err(ConfigError(
            "risk: need 0 < hard_distance < topup_distance < min_open_distance < 1".into(),
        ));
    }
    if !(rc.topup_distance < rc.topup_target_distance && rc.topup_target_distance < 1.0) {
        return Err(ConfigError(
            "risk: topup_target_distance must exceed topup_distance".into(),
        ));
    }
    if !(0.0 < rc.reduce_frac && rc.reduce_frac <= 1.0) {
        return Err(ConfigError("risk.reduce_frac must be in (0, 1]".into()));
    }
    Ok(rc)
}

/// `_single_leg_conf(r)` (config.py:605-615); validation only if enabled.
pub fn single_leg_conf(section: Option<&YamlNode>) -> Result<SingleLegConf, ConfigError> {
    let mut c = SingleLegConf::default();
    for (k, v) in section_items(section, "SingleLegConf")? {
        match k.as_str() {
            "enabled" => c.enabled = v.truthy(),
            "entry_bps" => c.entry_bps = coerce_f(&k, &v)?,
            "exit_bps" => c.exit_bps = coerce_f(&k, &v)?,
            "stop_bps" => c.stop_bps = coerce_f(&k, &v)?,
            "time_stop_sec" => c.time_stop_sec = coerce_f(&k, &v)?,
            "max_inventory_usd" => c.max_inventory_usd = coerce_f(&k, &v)?,
            "clip_usd" => c.clip_usd = coerce_f(&k, &v)?,
            _ => {
                return Err(ConfigError(format!(
                    "SingleLegConf.__init__() got an unexpected keyword argument '{k}'"
                )));
            }
        }
    }
    if c.enabled {
        if !(0.0 <= c.exit_bps && c.exit_bps < c.entry_bps) {
            return Err(ConfigError(
                "single_leg: need 0 <= exit_bps < entry_bps".into(),
            ));
        }
        if c.stop_bps <= 0.0 || c.time_stop_sec <= 0.0 || c.clip_usd <= 0.0 {
            return Err(ConfigError(
                "single_leg: stop_bps, time_stop_sec, clip_usd must be > 0".into(),
            ));
        }
        if c.clip_usd > c.max_inventory_usd {
            return Err(ConfigError(
                "single_leg: clip_usd must not exceed max_inventory_usd".into(),
            ));
        }
    }
    Ok(c)
}

/// `lead_lag_conf(section)`: parse the `lead_lag` YAML section; strict range validation only when
/// `enabled == true` (so an existing config can carry a disabled block without surprising errors).
#[allow(clippy::neg_cmp_op_on_partial_ord)] // NaN must fail these range checks explicitly
pub fn lead_lag_conf(section: Option<&YamlNode>) -> Result<LeadLagConf, ConfigError> {
    let mut c = LeadLagConf::default();
    for (k, v) in section_items(section, "LeadLagConf")? {
        let f = || coerce_f(&k, &v);
        match k.as_str() {
            "enabled" => c.enabled = v.truthy(),
            "leader_mode" => c.leader_mode = v.py_str(),
            "price_source" => c.price_source = v.py_str(),
            "stats_window_sec" => c.stats_window_sec = f()?,
            "basis_window_sec" => c.basis_window_sec = f()?,
            "grid_ms" => c.grid_ms = v.py_int().map_err(|e| ConfigError(format!("{k}: {e}")))?,
            "max_lag_sec" => c.max_lag_sec = f()?,
            "stats_refresh_sec" => c.stats_refresh_sec = f()?,
            "min_grid_samples" => {
                c.min_grid_samples = v.py_int().map_err(|e| ConfigError(format!("{k}: {e}")))?
            }
            "min_basis_samples" => {
                c.min_basis_samples = v.py_int().map_err(|e| ConfigError(format!("{k}: {e}")))?
            }
            "require_empirical_edge" => c.require_empirical_edge = v.truthy(),
            "min_llr" => c.min_llr = f()?,
            "min_lead_corr" => c.min_lead_corr = f()?,
            "min_impulse_samples" => {
                c.min_impulse_samples = v.py_int().map_err(|e| ConfigError(format!("{k}: {e}")))?
            }
            "min_follow_beta" => c.min_follow_beta = f()?,
            "min_hit_rate" => c.min_hit_rate = f()?,
            "prior_beta" => c.prior_beta = f()?,
            "beta_cap" => c.beta_cap = f()?,
            "empirical_horizon_sec" => c.empirical_horizon_sec = f()?,
            "empirical_max_events" => {
                c.empirical_max_events = v.py_int().map_err(|e| ConfigError(format!("{k}: {e}")))?
            }
            "impulse_window_sec" => c.impulse_window_sec = f()?,
            "min_impulse_bps" => c.min_impulse_bps = f()?,
            "min_impulse_zscore" => c.min_impulse_zscore = f()?,
            "vol_floor_bps" => c.vol_floor_bps = f()?,
            "signal_persist_sec" => c.signal_persist_sec = f()?,
            "max_leader_retrace_frac" => c.max_leader_retrace_frac = f()?,
            "min_disloc_bps" => c.min_disloc_bps = f()?,
            "max_follower_caught_frac" => c.max_follower_caught_frac = f()?,
            "min_net_edge_bps" => c.min_net_edge_bps = f()?,
            "latency_slip_buffer_bps" => c.latency_slip_buffer_bps = f()?,
            "entropy_order_latency_ms" => c.entropy_order_latency_ms = f()?,
            "hedge_order_latency_ms" => c.hedge_order_latency_ms = f()?,
            "entropy_feed_age_prior_ms" => c.entropy_feed_age_prior_ms = f()?,
            "hedge_feed_age_prior_ms" => c.hedge_feed_age_prior_ms = f()?,
            "min_feed_age_samples" => {
                c.min_feed_age_samples = v.py_int().map_err(|e| ConfigError(format!("{k}: {e}")))?
            }
            "max_leader_ex_age_ms" => c.max_leader_ex_age_ms = f()?,
            "max_follower_ex_age_ms" => c.max_follower_ex_age_ms = f()?,
            "entry_slippage_bps" => c.entry_slippage_bps = f()?,
            "max_follower_spread_bps" => c.max_follower_spread_bps = f()?,
            "max_leader_spread_bps" => c.max_leader_spread_bps = f()?,
            "max_volatility_bps" => c.max_volatility_bps = f()?,
            "max_position_usd" => c.max_position_usd = f()?,
            "max_order_notional_usd" => c.max_order_notional_usd = f()?,
            "min_hold_sec" => c.min_hold_sec = f()?,
            "max_hold_sec" => c.max_hold_sec = f()?,
            "adaptive_timeout_mult" => c.adaptive_timeout_mult = f()?,
            "take_fraction" => c.take_fraction = f()?,
            "take_profit_bps" => c.take_profit_bps = f()?,
            "tp_capture_frac" => c.tp_capture_frac = f()?,
            "min_tp_bps" => c.min_tp_bps = f()?,
            "converge_exit_bps" => c.converge_exit_bps = f()?,
            "trailing_activate_bps" => c.trailing_activate_bps = f()?,
            "trailing_drawdown_bps" => c.trailing_drawdown_bps = f()?,
            "leader_reversal_stop_bps" => c.leader_reversal_stop_bps = f()?,
            "leader_retrace_stop_bps" => c.leader_retrace_stop_bps = f()?,
            "disloc_vanish_bps" => c.disloc_vanish_bps = f()?,
            "adverse_stop_bps" => c.adverse_stop_bps = f()?,
            "exit_slippage_bps" => c.exit_slippage_bps = f()?,
            "stop_slippage_bps" => c.stop_slippage_bps = f()?,
            "max_exit_slippage_bps" => c.max_exit_slippage_bps = f()?,
            "exit_retry_sec" => c.exit_retry_sec = f()?,
            "max_exit_retries" => {
                c.max_exit_retries = v.py_int().map_err(|e| ConfigError(format!("{k}: {e}")))?
            }
            "leader_stale_exit_sec" => c.leader_stale_exit_sec = f()?,
            "post_trade_cooldown_sec" => c.post_trade_cooldown_sec = f()?,
            "post_loss_cooldown_sec" => c.post_loss_cooldown_sec = f()?,
            "max_consecutive_losses" => {
                c.max_consecutive_losses =
                    v.py_int().map_err(|e| ConfigError(format!("{k}: {e}")))?
            }
            "loss_cooldown_sec" => c.loss_cooldown_sec = f()?,
            "daily_loss_stop_usd" => c.daily_loss_stop_usd = f()?,
            "flatten_on_shutdown" => c.flatten_on_shutdown = v.truthy(),
            _ => {
                return Err(ConfigError(format!(
                    "LeadLagConf.__init__() got an unexpected keyword argument '{k}'"
                )))
            }
        }
    }
    if !c.enabled {
        return Ok(c);
    }
    if !matches!(c.leader_mode.as_str(), "entropy" | "hedge" | "auto") {
        return Err(ConfigError(
            "lead_lag.leader_mode must be 'entropy', 'hedge' or 'auto' / leader_mode 取值非法"
                .into(),
        ));
    }
    if !matches!(c.price_source.as_str(), "mid" | "micro") {
        return Err(ConfigError(
            "lead_lag.price_source must be 'mid' or 'micro' / price_source 取值非法".into(),
        ));
    }
    if !(50..=2000).contains(&c.grid_ms) {
        return Err(ConfigError("lead_lag.grid_ms must be in 50..=2000".into()));
    }
    if !(c.max_lag_sec > 0.0) || c.max_lag_sec * 1000.0 < c.grid_ms as f64 {
        return Err(ConfigError(
            "lead_lag.max_lag_sec must cover at least one grid step".into(),
        ));
    }
    if !(c.stats_window_sec > c.max_lag_sec && c.stats_window_sec > 0.0) {
        return Err(ConfigError(
            "lead_lag.stats_window_sec must exceed max_lag_sec".into(),
        ));
    }
    if !(c.basis_window_sec > 0.0) {
        return Err(ConfigError("lead_lag.basis_window_sec must be > 0".into()));
    }
    if !(c.min_impulse_bps > 0.0
        && c.min_disloc_bps > 0.0
        && c.min_net_edge_bps > 0.0
        && c.impulse_window_sec > 0.0)
    {
        return Err(ConfigError(
            "lead_lag: min_impulse_bps, min_disloc_bps, min_net_edge_bps and impulse_window_sec must be > 0".into(),
        ));
    }
    if !(c.take_fraction > 0.0 && c.take_fraction <= 1.0) {
        return Err(ConfigError(
            "lead_lag.take_fraction must be in (0, 1]".into(),
        ));
    }
    if !(c.prior_beta > 0.0 && c.prior_beta <= c.beta_cap && c.beta_cap <= 1.5) {
        return Err(ConfigError(
            "lead_lag: need 0 < prior_beta <= beta_cap <= 1.5".into(),
        ));
    }
    if !(0.0 <= c.max_follower_caught_frac && c.max_follower_caught_frac < 1.0) {
        return Err(ConfigError(
            "lead_lag.max_follower_caught_frac must be in [0, 1)".into(),
        ));
    }
    if !(0.0 <= c.max_leader_retrace_frac && c.max_leader_retrace_frac < 1.0) {
        return Err(ConfigError(
            "lead_lag.max_leader_retrace_frac must be in [0, 1)".into(),
        ));
    }
    if !(c.max_order_notional_usd > 0.0) {
        return Err(ConfigError(
            "lead_lag.max_order_notional_usd must be > 0".into(),
        ));
    }
    if c.max_position_usd != 0.0 && c.max_position_usd < c.max_order_notional_usd {
        return Err(ConfigError(
            "lead_lag.max_position_usd must be >= max_order_notional_usd (or 0 = close only)"
                .into(),
        ));
    }
    if !(0.0 <= c.min_hold_sec && c.min_hold_sec < c.max_hold_sec) {
        return Err(ConfigError(
            "lead_lag: need 0 <= min_hold_sec < max_hold_sec".into(),
        ));
    }
    if !(c.adverse_stop_bps > 0.0 && c.leader_reversal_stop_bps > 0.0) {
        return Err(ConfigError(
            "lead_lag: adverse_stop_bps and leader_reversal_stop_bps must be > 0".into(),
        ));
    }
    if !(c.take_profit_bps >= c.min_tp_bps && c.min_tp_bps > 0.0) {
        return Err(ConfigError(
            "lead_lag: need take_profit_bps >= min_tp_bps > 0".into(),
        ));
    }
    if !(c.exit_slippage_bps >= 0.0
        && c.stop_slippage_bps >= c.exit_slippage_bps
        && c.max_exit_slippage_bps >= c.stop_slippage_bps)
    {
        return Err(ConfigError(
            "lead_lag: need 0 <= exit_slippage_bps <= stop_slippage_bps <= max_exit_slippage_bps"
                .into(),
        ));
    }
    if !(c.daily_loss_stop_usd > 0.0 && c.leader_stale_exit_sec > 0.0) {
        return Err(ConfigError(
            "lead_lag: daily_loss_stop_usd and leader_stale_exit_sec must be > 0".into(),
        ));
    }
    if !(c.vol_floor_bps > 0.0) {
        return Err(ConfigError("lead_lag.vol_floor_bps must be > 0".into()));
    }
    if !(c.stats_refresh_sec > 0.0) {
        return Err(ConfigError("lead_lag.stats_refresh_sec must be > 0".into()));
    }
    if !(c.exit_retry_sec > 0.0) {
        return Err(ConfigError("lead_lag.exit_retry_sec must be > 0".into()));
    }
    if !(c.signal_persist_sec >= 0.0) {
        return Err(ConfigError(
            "lead_lag.signal_persist_sec must be >= 0".into(),
        ));
    }
    if !(c.min_impulse_zscore >= 0.0) {
        return Err(ConfigError(
            "lead_lag.min_impulse_zscore must be >= 0".into(),
        ));
    }
    if !(c.entropy_order_latency_ms >= 0.0
        && c.hedge_order_latency_ms >= 0.0
        && c.entropy_feed_age_prior_ms >= 0.0
        && c.hedge_feed_age_prior_ms >= 0.0
        && c.max_leader_ex_age_ms >= 0.0
        && c.max_follower_ex_age_ms >= 0.0)
    {
        return Err(ConfigError(
            "lead_lag: order_latency_ms, feed_age_prior_ms and max_*_ex_age_ms must be >= 0".into(),
        ));
    }
    if c.min_grid_samples < 1 || c.min_basis_samples < 1 || c.min_impulse_samples < 1
        || c.empirical_max_events < 1 || c.min_feed_age_samples < 1
    {
        return Err(ConfigError(
            "lead_lag: min_grid_samples, min_basis_samples, min_impulse_samples, empirical_max_events and min_feed_age_samples must be >= 1".into(),
        ));
    }
    Ok(c)
}

/// SHADOW mode: inject the public read identity from CLI flags (no keys). Sets
/// `entropy.hl_creds = HlCreds{private_key: None, account_address: Some(addr)}` and
/// `hedge.lighter_creds = LighterCreds{account_index: Some(idx), api_key_index: None, api_private_key: None}`.
pub fn inject_read_identity(cfg: &mut Config, hl_address: &str, lighter_account_index: i64) {
    cfg.entropy.hl_creds = Some(HlCreds {
        private_key: None,
        account_address: Some(hl_address.to_string()),
    });
    if cfg.hedge.kind == ConfVenueKind::Lighter {
        cfg.hedge.lighter_creds = Some(LighterCreds {
            account_index: Some(lighter_account_index),
            api_key_index: None,
            api_private_key: None,
        });
    }
}
