//! [H] Entry point (`main.py`): CLI, mode switch, config, logging, hard limits, runtime, signals, exit codes.
//!
//! Spec: risk-io.md §2 (CLI, startup order, amain, exit codes 0/1/2), §3 (logging setup), config.md §1;
//! engine-1.md C1-4 (exit paths by exception type); INDEX.md §2, §4 hazard 1 (shadow P0).
//!
//! Startup order (keep it):
//! 1. parse CLI (usage error -> exit 2, like argparse); [`mode_from_cli`] (refuses LIVE unless BOTH
//!    `--live` and `--i-understand-real-money`; SHADOW needs `--hl-address` and `--lighter-account-index`).
//! 2. `config::load_config(config, env, symbol, hedge)` with `EnvSource::None` in SHADOW (never reads
//!    `.env`) / `EnvSource::DotEnv(--env-file)` in LIVE. `ConfigError` -> stderr `config error: {e}`, exit 2;
//!    other errors -> traceback-shaped stderr, exit 1. SHADOW: `config::inject_read_identity`.
//! 3. `PathPlan::for_mode` (SHADOW: `assert_shadow_safe`, refuse to start on violation, exit 2); create
//!    `--log-dir`.
//! 4. `logfmt::init(Sink::File(<log-dir>/engine-rs-<SYM>.log) | Sink::Stderr, Level::from_config(cfg.log_level))`.
//! 5. hard limits (both modes; the shadow mirrors the clamped LIVE config): `limits::apply_and_log` with
//!    `ENTROPY_HARD_LIMITS` (LIVE: after the dotenv overlay; SHADOW: `--hard-limits` or the process env);
//!    `HardLimitError` -> exit 2.
//! 6. install the rustls ring provider; build `tokio::runtime::Builder::new_current_thread().enable_all()`
//!    and a `LocalSet`; inside: HTTP client, venues (`venue::make_venue`; SHADOW wraps each with
//!    `shadow::ShadowVenue::wrap`), `Engine::new`, set `mirror_cfg` (SHADOW unless `--no-mirror`; live
//!    guard unless `--no-mirror-guard`) and `harness` (SHADOW: midline mirror unless `--no-mirror-midline`),
//!    SIGINT/SIGTERM -> `request_stop`, `engine.run()`.
//! 7. `StartupError::Runtime(m)` -> stderr `startup error: {m}` (+ SHADOW log), exit 1; `Other` ->
//!    traceback-shaped stderr, exit 1; clean return -> exit 0.

use clap::Parser;
use entropy_arb_rs::config::{self, EnvSource, LoadError, VenueConf};
use entropy_arb_rs::engine::{Engine, PathPlan, RunMode, StartupError};
use entropy_arb_rs::limits::{self, LimitsError};
use entropy_arb_rs::logfmt::{self, names, Level, Sink};
use entropy_arb_rs::recorder::MinuteRecorder;
use entropy_arb_rs::shadow::{Harness, HarnessConfig, LiveGuard, MirrorConfig, ShadowVenue, SimParams};
use entropy_arb_rs::venue::{self, LighterOptions, Venue, VenueError, VenueId};
use entropy_arb_rs::{log_info, log_warning};
use std::path::PathBuf;
use std::process::ExitCode;
use std::rc::Rc;

/// Default Lighter signer path (lighter-python's `signers/` inside a venv); override with `--signer-dir`.
pub const DEFAULT_LIGHTER_SIGNER: &str = "/opt/bot/.venv/lib/python3.12/site-packages/lighter/signers/lighter-signer-linux-amd64.so";

/// File name of the Go signer for this platform inside `--signer-dir` (lighter-python `signers/`).
pub fn signer_file_name() -> &'static str {
    if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        "lighter-signer-darwin-arm64.dylib"
    } else if cfg!(target_os = "macos") {
        "lighter-signer-darwin-amd64.dylib"
    } else if cfg!(target_arch = "aarch64") {
        "lighter-signer-linux-arm64.so"
    } else {
        "lighter-signer-linux-amd64.so"
    }
}

/// Command line. Python flags (`--symbol`, `--hedge`, `--config`, `--env-file`, `--record-only`, `--cn`,
/// `--dashboard`/`--no-dashboard`) keep their names; Rust-only flags select the mode and the shadow inputs.
#[derive(Debug, Clone, Parser)]
#[command(
    name = "entropy-arb-rs",
    about = "Two-venue arbitrage Entropy vs Lighter (Rust port). Default --shadow: no exchange writes, no keys."
)]
pub struct Cli {
    /// Traded symbol (e.g. TKN).
    #[arg(long)]
    pub symbol: String,
    /// Hedge venue (main.py choices; default: lighter).
    #[arg(long, value_name = "VENUE", value_parser = ["lighter", "lighter-rh", "tradexyz", "variational"])]
    pub hedge: String,
    /// YAML config (e.g. /opt/bot-tkn/config-TKN.yaml).
    #[arg(long, default_value = "config.yaml")]
    pub config: PathBuf,
    /// .env file — read in LIVE mode only.
    #[arg(long, default_value = ".env")]
    pub env_file: PathBuf,
    /// main.py `--record-only`: only collect minute data (books + recorder); no strategy, no orders, no
    /// hard limits, no keys.
    #[arg(long)]
    pub record_only: bool,
    /// Shadow mode (default): simulate sends, never write to an exchange.
    #[arg(long, conflicts_with = "live")]
    pub shadow: bool,
    /// LIVE trading. Refused unless --i-understand-real-money is also given.
    #[arg(long)]
    pub live: bool,
    /// Second confirmation for --live.
    #[arg(long)]
    pub i_understand_real_money: bool,
    /// SHADOW: the only directory the process writes into.
    #[arg(long, default_value = "/opt/bot-tkn-rs/logs")]
    pub log_dir: PathBuf,
    /// SHADOW: the live Python bot's working directory (read-only inputs).
    #[arg(long, default_value = "/opt/bot-tkn")]
    pub live_dir: PathBuf,
    /// SHADOW: HL master account address for public /info reads (never from .env).
    #[arg(long)]
    pub hl_address: Option<String>,
    /// SHADOW: Lighter account index for public account reads (never from .env).
    #[arg(long)]
    pub lighter_account_index: Option<i64>,
    /// Hard-limits file (default: $ENTROPY_HARD_LIMITS or /etc/entropy-arb/hard_limits.yaml).
    #[arg(long)]
    pub hard_limits: Option<PathBuf>,
    /// LIVE: Lighter Go signer shared library.
    #[arg(long, default_value = DEFAULT_LIGHTER_SIGNER)]
    pub lighter_signer: PathBuf,
    /// LIVE: directory holding the lighter-python signer libraries (overrides --lighter-signer with the
    /// platform's file, e.g. lighter-signer-linux-amd64.so).
    #[arg(long)]
    pub signer_dir: Option<PathBuf>,
    /// SHADOW: simulated Entropy order latency (ms) before the book walk.
    #[arg(long, default_value_t = 0.0)]
    pub sim_latency_entropy_ms: f64,
    /// SHADOW: simulated Lighter order latency (ms) before the book walk.
    #[arg(long, default_value_t = 0.0)]
    pub sim_latency_hedge_ms: f64,
    /// SHADOW: add each venue's measured feed age (`OrderBook::lag_sec`) to its simulated order
    /// latency so ShadowVenue walks the book a real order meets (Tokyo: e.g. 150ms + ~225ms HL age).
    #[arg(long, alias = "sim-latency-feed-comp")]
    pub sim_feed_comp: bool,
    /// SHADOW: virtual collateral (USD) per venue reported to margin sizing and the risk gate instead of
    /// the dummy query account's real balance (env fallback `SHADOW_VIRTUAL_EQUITY_USD`). Unset = real.
    #[arg(long)]
    pub sim_equity_usd: Option<f64>,
    /// SHADOW: disable the mirror task (positions/lots from live).
    #[arg(long)]
    pub no_mirror: bool,
    /// SHADOW: do not follow the live midline (the shadow applies its own midline, as before).
    #[arg(long)]
    pub no_mirror_midline: bool,
    /// SHADOW: mirror even while the live bot is mid-execution (no live in-flight / net guard).
    #[arg(long)]
    pub no_mirror_guard: bool,
    /// SHADOW: periodic mirror interval.
    #[arg(long, default_value_t = 30.0)]
    pub mirror_interval_sec: f64,
    /// SHADOW: mirror delay after a live trades-CSV append.
    #[arg(long, default_value_t = 6.0)]
    pub mirror_delay_sec: f64,
    /// Accepted for CLI parity with main.py (the Rust port has no dashboard).
    #[arg(long, conflicts_with = "dashboard")]
    pub no_dashboard: bool,
    /// Accepted for CLI parity with main.py; ignored (no dashboard in the Rust port).
    #[arg(long)]
    pub dashboard: bool,
    /// Accepted for CLI parity with main.py (dashboard language); ignored.
    #[arg(long)]
    pub cn: bool,
    /// Override Hyperliquid WebSocket URL (e.g. ws://127.0.0.1:8787 for local hl-hub).
    #[arg(long)]
    pub hl_ws_url: Option<String>,
    /// LIVE only: check keys, signers, identities and positions, then exit (no leverage call, no order).
    #[arg(long)]
    pub preflight: bool,
}

/// The P0 mode gate. LIVE requires BOTH `--live` and `--i-understand-real-money`; anything else is SHADOW,
/// which requires the public read identity flags (except `--record-only`, which reads no account).
pub fn mode_from_cli(cli: &Cli) -> Result<RunMode, String> {
    if cli.live || cli.i_understand_real_money {
        if !(cli.live && cli.i_understand_real_money) {
            return Err("refusing to trade: LIVE mode needs BOTH --live and --i-understand-real-money".to_string());
        }
        return Ok(RunMode::Live);
    }
    if cli.record_only {
        return Ok(RunMode::Shadow);
    }
    if cli.hl_address.is_none() || cli.lighter_account_index.is_none() {
        return Err("shadow mode needs --hl-address and --lighter-account-index (public reads; .env is never read)".to_string());
    }
    if let Some(a) = &cli.hl_address {
        if !is_hex_address(a) {
            return Err(format!("--hl-address {a:?} is not a 0x-prefixed 40-hex-digit address"));
        }
    }
    Ok(RunMode::Shadow)
}

/// SHADOW virtual equity: `--sim-equity-usd`, else env `SHADOW_VIRTUAL_EQUITY_USD`; non-finite or
/// non-positive values (and an unparsable env value, with a warning) mean "use the real account".
pub fn sim_equity_usd(flag: Option<f64>) -> Option<f64> {
    let v = match flag {
        Some(v) => v,
        None => match std::env::var("SHADOW_VIRTUAL_EQUITY_USD") {
            Ok(s) if !s.trim().is_empty() => match s.trim().parse::<f64>() {
                Ok(v) => v,
                Err(_) => {
                    eprintln!("[SIM] ignoring SHADOW_VIRTUAL_EQUITY_USD={s:?}: not a number");
                    return None;
                }
            },
            _ => return None,
        },
    };
    (v.is_finite() && v > 0.0).then_some(v)
}

fn is_hex_address(a: &str) -> bool {
    a.len() == 42 && (a.starts_with("0x") || a.starts_with("0X")) && a[2..].chars().all(|c| c.is_ascii_hexdigit())
}

/// The Lighter signer library path (LIVE only opens it).
pub fn signer_path(cli: &Cli) -> PathBuf {
    match &cli.signer_dir {
        Some(d) => d.join(signer_file_name()),
        None => cli.lighter_signer.clone(),
    }
}

/// Python's uncaught-exception output (traceback on stderr, exit 1), shaped for the alert/watchdog parsers.
fn print_traceback(class: &str, msg: &str) {
    let last = if msg.is_empty() { class.to_string() } else { format!("{class}: {msg}") };
    logfmt::print_stderr(&format!("Traceback (most recent call last):\n  File \"main.rs\", line 0, in main\n{last}"));
}

/// main.py:152-156 (+ the uncaught case).
fn startup_failure(e: StartupError) -> ExitCode {
    match e {
        StartupError::Runtime(m) => logfmt::print_stderr(&format!("startup error: {m}")),
        StartupError::Other(err) => print_traceback(&err.class, &err.msg),
    }
    ExitCode::from(1)
}

/// SIGINT/SIGTERM -> `request_stop` (main.py:59-60). Idempotent: a second signal does nothing more.
fn spawn_signal_handlers(eng: &Rc<Engine>) {
    use tokio::signal::unix::{signal, SignalKind};
    for kind in [SignalKind::interrupt(), SignalKind::terminate()] {
        let Ok(mut s) = signal(kind) else {
            continue;
        };
        let weak = Rc::downgrade(eng);
        tokio::task::spawn_local(async move {
            while s.recv().await.is_some() {
                match weak.upgrade() {
                    Some(eng) => eng.request_stop(),
                    None => return,
                }
            }
        });
    }
}

/// `--record-only` (engine.py `_run_inner` with `record_only=True`): markets, the `pair ...` line, the
/// RECORD-ONLY warning, public book feeds and the recorder until a signal; then the shutdown line.
async fn run_record_only(eng: &Rc<Engine>) -> Result<(), StartupError> {
    let (a, b) = tokio::join!(eng.entropy().load_market(), eng.hedge().load_market());
    a?;
    b?;
    eng.st.borrow_mut().markets_ready = true;
    eng.set_pair_constants();
    log_warning!(names::ENGINE, "RECORD-ONLY — collecting minute data, no strategy, no orders");
    let mut tasks = Vec::new();
    for id in VenueId::ALL {
        tasks.extend(eng.v(id).start_tasks(Rc::clone(&eng.feed_stop), eng.notify_fn(), false));
    }
    let (rec_path, staleness) = (eng.paths.recorder_csv.clone(), eng.cfg.borrow().staleness_sec);
    let rec = MinuteRecorder::new(rec_path, eng.entropy().book(), eng.hedge().book(), staleness);
    *eng.recorder_rows.borrow_mut() = Some(Rc::clone(&rec.rows_written));
    let rec_task = tokio::task::spawn_local(rec.run(Rc::clone(&eng.stop)));
    // DEVIATION: the record-only status loop is not run (G's status loop assumes a trading engine).
    eng.stop.wait().await;
    let _ = rec_task.await;
    eng.feed_stop.set();
    for t in &tasks {
        t.handle.abort();
    }
    for t in tasks {
        let _ = t.handle.await;
    }
    for id in VenueId::ALL {
        eng.v(id).close().await;
    }
    let st = eng.st.borrow();
    log_info!(
        names::ENGINE,
        "shutdown — %d trades, %d hedges, exp edge $%.4f, fill edge $%.4f",
        st.trades,
        st.hedges,
        st.total_exp_edge,
        st.total_fill_edge
    );
    Ok(())
}

/// Replaces `venue::make_venue` (tests: in-process fake venues, no network). In SHADOW the result is
/// still wrapped by `ShadowVenue`, exactly like a real venue.
pub type VenueMaker = Box<dyn Fn(VenueId, &VenueConf, &config::Config) -> Result<Rc<dyn Venue>, VenueError>>;
/// Callback that receives the engine before `run()`.
pub type EngineHook = Box<dyn FnOnce(&Rc<Engine>)>;

/// Embedding / test hooks. The binary uses `Hooks::default()` (real venues, nothing injected).
#[derive(Default)]
pub struct Hooks {
    /// Build the inner venues with this instead of `venue::make_venue`.
    pub make_venue: Option<VenueMaker>,
    /// Called once with the engine right before `run()` (on the LocalSet; e.g. to schedule a stop).
    pub on_engine: Option<EngineHook>,
}

/// Everything after the config + logging setup that runs on the single-threaded runtime.
async fn amain(cfg: config::Config, cli: Cli, mode: RunMode, paths: PathPlan, hooks: Hooks) -> Result<(), StartupError> {
    let Hooks { make_venue, on_engine } = hooks;
    let ll_enabled = cfg.lead_lag.enabled;
    let (entropy, hedge) = match &make_venue {
        Some(mk) => (mk(VenueId::Entropy, &cfg.entropy, &cfg)?, mk(VenueId::Hedge, &cfg.hedge, &cfg)?),
        None => {
            let http = venue::make_http_client()?;
            let lopts = LighterOptions { signer_lib: signer_path(&cli) };
            (
                venue::make_venue(VenueId::Entropy, &cfg.entropy, &cfg, &http, &lopts)?,
                venue::make_venue(VenueId::Hedge, &cfg.hedge, &cfg, &http, &lopts)?,
            )
        }
    };
    let (entropy, hedge): (Rc<dyn Venue>, Rc<dyn Venue>) = if mode.is_shadow() {
        let sim = SimParams {
            latency_entropy_sec: cli.sim_latency_entropy_ms.max(0.0) / 1000.0,
            latency_hedge_sec: cli.sim_latency_hedge_ms.max(0.0) / 1000.0,
            feed_age_comp: cli.sim_feed_comp,
            virtual_equity_usd: sim_equity_usd(cli.sim_equity_usd),
        };
        if let Some(eq) = sim.virtual_equity_usd {
            eprintln!("[SIM] virtual equity ${eq:.0} per venue (margin sizing / risk gate)");
        }
        (ShadowVenue::wrap(entropy, sim), ShadowVenue::wrap(hedge, sim))
    } else {
        (entropy, hedge)
    };
    let eng = Engine::new(cfg, mode, paths, entropy, hedge)?;
    if mode.is_shadow() && ll_enabled {
        // Lead-lag keeps its own simulated book: never let the live-bot mirror overwrite it with chain
        // positions (the strategy is standalone in --shadow).
        log_info!(entropy_arb_rs::logfmt::names::SHADOW, "[SHADOW] lead-lag standalone simulation (mirror disabled)");
    }
    if mode.is_shadow() && !cli.no_mirror && !cli.record_only && !ll_enabled {
        if let (Some(t), Some(l)) = (eng.paths.live_trades_csv.clone(), eng.paths.live_lots_json.clone()) {
            let mut mc = MirrorConfig::new(t, l);
            mc.interval_sec = cli.mirror_interval_sec;
            mc.after_trade_delay_sec = cli.mirror_delay_sec;
            if !cli.no_mirror_guard {
                mc.live_guard = Some(LiveGuard::default());
            }
            *eng.mirror_cfg.borrow_mut() = Some(mc);
        }
    }
    // SHADOW live-log harness (DESIGN §12.24): midline mirror and/or the mirror guard's live-log input.
    // Lead-lag does not use the midline, so the harness is disabled with the mirror.
    if mode.is_shadow() && !cli.record_only && !ll_enabled {
        let guard_on = eng.mirror_cfg.borrow().as_ref().is_some_and(|m| m.live_guard.is_some());
        if let (true, Some(log)) = (guard_on || !cli.no_mirror_midline, eng.paths.live_console_log.clone()) {
            let h = Harness::new(HarnessConfig::new(log, !cli.no_mirror_midline), &eng.cfg.borrow());
            *eng.harness.borrow_mut() = Some(h);
        }
    }
    spawn_signal_handlers(&eng);
    eng.preflight.set(cli.preflight);
    if let Some(f) = on_engine {
        f(&eng);
    }
    if cli.record_only {
        run_record_only(&eng).await
    } else {
        eng.run().await
    }
}

/// Steps 2-7 of the module docs. Returns the process exit code.
fn run(cli: Cli, mode: RunMode) -> ExitCode {
    run_with(cli, mode, Hooks::default())
}

/// [`run`] with injected [`Hooks`] (the shadow smoke test drives the full startup through this).
pub fn run_with(cli: Cli, mode: RunMode, hooks: Hooks) -> ExitCode {
    // 2. config. SHADOW never opens .env (EnvSource::None); LIVE overlays it like load_dotenv(override=True).
    let env = match mode {
        RunMode::Shadow => EnvSource::None,
        RunMode::Live => EnvSource::DotEnv { path: cli.env_file.clone() },
    };
    let mut cfg = match config::load_config(&cli.config, &env, &cli.symbol, &cli.hedge) {
        Ok(c) => c,
        Err(LoadError::Config(e)) => {
            logfmt::print_stderr(&format!("config error: {e}"));
            return ExitCode::from(2);
        }
        Err(LoadError::Other(m)) => {
            print_traceback("Exception", &m);
            return ExitCode::from(1);
        }
    };
    if let Some(url) = &cli.hl_ws_url {
        if !(url.starts_with("ws://") || url.starts_with("wss://")) {
            logfmt::print_stderr(&format!(
                "config error: --hl-ws-url must start with ws:// or wss://, got {url:?}"
            ));
            return ExitCode::from(2);
        }
        cfg.hl_ws_url = url.clone();
    }
    if mode.is_shadow() {
        if let (Some(a), Some(i)) = (&cli.hl_address, cli.lighter_account_index) {
            config::inject_read_identity(&mut cfg, a, i);
        }
    }

    // 3. paths (SHADOW: every write under --log-dir, refuse anything else)
    let paths = match PathPlan::for_mode(mode, &cfg, &cli.live_dir, &cli.log_dir) {
        Ok(p) => p,
        Err(e) => {
            logfmt::print_stderr(&format!("refusing to start: {e}"));
            return ExitCode::from(2);
        }
    };
    if mode.is_shadow() {
        if let Err(e) = std::fs::create_dir_all(&paths.log_dir) {
            logfmt::print_stderr(&format!("refusing to start: cannot create --log-dir {}: {e}", paths.log_dir.display()));
            return ExitCode::from(2);
        }
        // again, now that the directory exists (symlinks resolved)
        if let Err(e) = paths.assert_shadow_safe() {
            logfmt::print_stderr(&format!("refusing to start: {e}"));
            return ExitCode::from(2);
        }
    }

    // 4. logging (SHADOW: own file; LIVE: stderr -> systemd console log, like Python)
    let sink = match &paths.engine_log {
        Some(p) if mode.is_shadow() => Sink::File(p.clone()),
        _ => Sink::Stderr,
    };
    if let Err(e) = logfmt::init(sink, Level::from_config(&cfg.log_level)) {
        logfmt::print_stderr(&format!("startup error: cannot open the log: {e}"));
        return ExitCode::from(1);
    }
    // A Rust panic (a porting bug, e.g. a RefCell double borrow) ends only the task it happens in; Python
    // would have logged the exception. Make it visible on stderr AND in the shadow log (Rust-only text;
    // `{info}` carries the location and the message, so the default hook is not chained).
    std::panic::set_hook(Box::new(|info| {
        logfmt::print_stderr_try(&format!("Traceback (most recent call last):\n  File \"main.rs\", line 0, in main\nPanicException: {info}"));
    }));
    // 5. hard limits (main.py:133-145), not with --record-only. SHADOW reads the same file read-only.
    if !cli.record_only {
        // LIVE: the process env after the dotenv overlay (load_config); SHADOW: the process env.
        let env_value: Option<String> = match &cli.hard_limits {
            Some(p) => Some(p.display().to_string()),
            None => std::env::var("ENTROPY_HARD_LIMITS").ok(),
        };
        match limits::apply_and_log(&mut cfg, &cli.symbol, env_value.as_deref()) {
            Ok(_) => {}
            Err(LimitsError::Limit(_)) => return ExitCode::from(2), // CRITICAL already logged
            Err(LimitsError::Other(m)) => {
                print_traceback("Exception", &m);
                return ExitCode::from(1);
            }
        }
    }

    // Rust-only line, after the [LIMITS] startup lines (they stay the first lines of a start, as in Python)
    if mode.is_shadow() {
        log_info!(
            names::SHADOW,
            "[SHADOW] no exchange writes, no keys; writing only under %s; live inputs (read-only) from %s; HL %s, Lighter account %s",
            paths.log_dir.display().to_string(),
            paths.live_dir.display().to_string(),
            cli.hl_address.clone().unwrap_or_else(|| "-".to_string()),
            cli.lighter_account_index.map_or_else(|| "-".to_string(), |i| i.to_string())
        );
    }

    // 6. TLS provider + single-threaded runtime + LocalSet
    let _ = rustls::crypto::ring::default_provider().install_default();
    let rt = match tokio::runtime::Builder::new_current_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            print_traceback("OSError", &e.to_string());
            return ExitCode::from(1);
        }
    };
    let local = tokio::task::LocalSet::new();
    let res = local.block_on(&rt, amain(cfg, cli, mode, paths, hooks));
    // 7. exit codes
    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => startup_failure(e),
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let mode = match mode_from_cli(&cli) {
        Ok(m) => m,
        Err(e) => {
            logfmt::print_stderr(&e);
            return ExitCode::from(2);
        }
    };
    run(cli, mode)
}
