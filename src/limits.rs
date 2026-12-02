//! [B] Hard limits (`entropy_arb/hard_limits.py`).
//!
//! Spec: config.md §3 (path/load/enforce, quirks H1..), §1 step 5 (main.py:133-145 logging + exit codes),
//! risk-io.md §3.6; tests.md §2.3. Default path `/etc/entropy-arb/hard_limits.yaml` (see
//! `hard_limits.example.yaml`).
//!
//! Both modes enforce the limits (the shadow must reproduce the LIVE config, which is clamped). The file
//! is read once, read-only. Log lines go to the `root` logger exactly as main.py prints them.

use crate::config::{py_os_error_repr, read_yaml_file, Config, YamlNode};
use crate::logfmt::names;
use crate::pyfmt::fmt_g;
use std::path::Path;

/// hard_limits.py:24
pub const DEFAULT_PATH: &str = "/etc/entropy-arb/hard_limits.yaml";

/// `HardLimitError(RuntimeError)` -> CRITICAL `[LIMITS] %s` + exit 2.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[error("{0}")]
pub struct HardLimitError(pub String);

/// Failure of `load`/`enforce`: `Limit` -> exit 2 (logged CRITICAL); `Other` -> Python traceback, exit 1
/// (non-mapping root, non-dict symbol entry, `float(None)`, ... config.md §3.4).
#[derive(Debug, thiserror::Error)]
pub enum LimitsError {
    #[error("{0}")]
    Limit(#[from] HardLimitError),
    #[error("{0}")]
    Other(String),
}

/// `path()` (hard_limits.py:31-32): `os.getenv("ENTROPY_HARD_LIMITS", DEFAULT_PATH)` (set-but-empty -> "").
/// `env_value` is the variable's value as seen by the process (LIVE: after the dotenv overlay;
/// SHADOW: the process env or `--hard-limits`).
pub fn path(env_value: Option<&str>) -> String {
    env_value.unwrap_or(DEFAULT_PATH).to_string()
}

/// `load(p)` (hard_limits.py:35-46): missing -> `hard limits file {p} missing — live trading refused`;
/// unreadable/YAML error -> `hard limits file {p} unreadable: {e!r}`; `symbols` not a mapping ->
/// `hard limits file {p}: no 'symbols' section`; non-mapping root -> `LimitsError::Other` (quirk).
///
/// `p` must already be resolved with [`path`] (Python's `p or path()` re-resolution is done by the
/// caller; an empty `p` here behaves like Python's set-but-empty `ENTROPY_HARD_LIMITS`: `open("")` fails
/// with FileNotFoundError -> "missing").
pub fn load(p: &str) -> Result<YamlNode, LimitsError> {
    let parsed = if p.is_empty() {
        Err(std::io::Error::from(std::io::ErrorKind::NotFound))
    } else {
        read_yaml_file(Path::new(p))
    };
    let d = match parsed {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(HardLimitError(format!("hard limits file {p} missing \u{2014} live trading refused")).into())
        }
        Err(e) => {
            return Err(HardLimitError(format!("hard limits file {p} unreadable: {}", py_os_error_repr(&e))).into())
        }
        // DEVIATION: the repr of a PyYAML exception (`ScannerError(...)`) cannot be reproduced byte for byte.
        Ok(Err(ye)) => return Err(HardLimitError(format!("hard limits file {p} unreadable: YAMLError({:?})", ye.0)).into()),
        Ok(Ok(n)) => n,
    };
    // `yaml.safe_load(fh) or {}`
    let d = if d.truthy() { d } else { YamlNode::Map(Vec::new()) };
    // PY-QUIRK: config.md §3.2 — a non-mapping root raises AttributeError outside the try (traceback, exit 1).
    if d.as_map().is_none() {
        return Err(LimitsError::Other(format!(
            "AttributeError: '{}' object has no attribute 'get'",
            d.py_type_name()
        )));
    }
    if !matches!(d.get("symbols"), Some(YamlNode::Map(_))) {
        return Err(HardLimitError(format!("hard limits file {p}: no 'symbols' section")).into());
    }
    Ok(d)
}

/// `d.get(key)` on a node that must be a dict (`AttributeError` otherwise).
fn dict_get<'a>(d: &'a YamlNode, key: &str) -> Result<Option<&'a YamlNode>, LimitsError> {
    match d {
        YamlNode::Map(_) => Ok(d.get(key)),
        other => Err(LimitsError::Other(format!("AttributeError: '{}' object has no attribute 'get'", other.py_type_name()))),
    }
}

/// `float(d.get(key, default))`.
fn get_float(d: &YamlNode, key: &str, default: f64) -> Result<f64, LimitsError> {
    match dict_get(d, key)? {
        Some(n) => n.py_float().map_err(LimitsError::Other),
        None => Ok(default),
    }
}

/// `bool(d.get(key, False))` (truthiness).
fn get_truthy(d: &YamlNode, key: &str) -> Result<bool, LimitsError> {
    Ok(dict_get(d, key)?.is_some_and(|n| n.truthy()))
}

/// `f"{x:g}"`.
fn g(x: f64) -> String {
    fmt_g(x, 6)
}

/// `enforce(cfg, symbol, limits)` (hard_limits.py:49-99): clamps in place, returns change lines in the
/// exact order of config.md §3.3 (`{name} {cur:g} -> {lim:g}` etc.), ALWAYS sets `cfg.hard_cap_usd`.
pub fn enforce(cfg: &mut Config, symbol: &str, limits: &YamlNode) -> Result<Vec<String>, LimitsError> {
    let mut out: Vec<String> = Vec::new();
    let empty = YamlNode::Map(Vec::new());
    // sym = (limits.get("symbols") or {}).get(symbol.upper()) or {}
    let symbols = match dict_get(limits, "symbols")? {
        Some(s) if s.truthy() => s,
        _ => &empty,
    };
    // PY-QUIRK: config.md §3.4 / CC-2 — the raw CLI symbol is upper-cased, not stripped.
    let sym = match dict_get(symbols, &symbol.to_uppercase())? {
        Some(s) if s.truthy() => s,
        _ => &empty,
    };
    // PY-QUIRK: config.md §3.4 H1 — unlisted symbol -> max_pos 0 (and hard_cap_usd 0 = "no ceiling").
    let max_pos = get_float(sym, "max_position_usd", 0.0)?;
    let max_lev = match dict_get(sym, "max_leverage")? {
        Some(n) => n.py_int().map_err(LimitsError::Other)?,
        None => 1,
    };

    // 1. static caps (entropy then hedge)
    for v in [&mut cfg.entropy, &mut cfg.hedge] {
        if v.cap_usd > max_pos {
            out.push(format!("{} max_position_usd {} -> {}", v.label, g(v.cap_usd), g(max_pos)));
            v.cap_usd = max_pos;
        }
    }
    // 2. leverage (int; `{cur:g}` of an int formats like the float)
    // PY-QUIRK: config.md §8.12 — no re-validation; `max_leverage: 0` sets leverage 0.
    if cfg.leverage > max_lev {
        out.push(format!("leverage {} -> {}", g(cfg.leverage as f64), g(max_lev as f64)));
        cfg.leverage = max_lev;
    }
    // 3. order size
    let max_order = get_float(limits, "max_order_notional_usd", 300.0)?;
    if cfg.max_order_notional > max_order {
        out.push(format!("max_order_notional_usd {} -> {}", g(cfg.max_order_notional), g(max_order)));
        cfg.max_order_notional = max_order;
    }
    // 3b. lead-lag caps (only when the module is enabled; the legacy output is byte-identical otherwise)
    if cfg.lead_lag.enabled {
        let daily_stop = get_float(limits, "daily_loss_stop_usd", 50.0)?;
        let ll = &mut cfg.lead_lag;
        if ll.max_position_usd > max_pos {
            out.push(format!("lead_lag.max_position_usd {} -> {}", g(ll.max_position_usd), g(max_pos)));
            ll.max_position_usd = max_pos;
        }
        if ll.max_order_notional_usd > max_order {
            out.push(format!("lead_lag.max_order_notional_usd {} -> {}", g(ll.max_order_notional_usd), g(max_order)));
            ll.max_order_notional_usd = max_order;
        }
        if ll.daily_loss_stop_usd > daily_stop {
            out.push(format!("lead_lag.daily_loss_stop_usd {} -> {}", g(ll.daily_loss_stop_usd), g(daily_stop)));
            ll.daily_loss_stop_usd = daily_stop;
        }
    }
    // 4. no-loss exit
    let floor = get_float(limits, "min_exit_edge_bps", 0.5)?;
    if !cfg.no_loss_exit {
        cfg.no_loss_exit = true;
        out.push("no_loss_exit false -> true".to_string());
    }
    if cfg.exit_min_edge_bps < floor {
        out.push(format!("exit_min_edge_bps {} -> {}", g(cfg.exit_min_edge_bps), g(floor)));
        cfg.exit_min_edge_bps = floor;
    }
    // 5. risk gate
    let rc = &mut cfg.risk;
    if !rc.enabled {
        rc.enabled = true;
        out.push("risk.enabled false -> true".to_string());
    }
    let mod_ = get_float(limits, "min_open_distance", 0.07)?;
    if rc.min_open_distance < mod_ {
        out.push(format!("risk.min_open_distance {} -> {}", g(rc.min_open_distance), g(mod_)));
        rc.min_open_distance = mod_;
    }
    let res = get_float(limits, "min_reserve_usd", 20.0)?;
    if rc.reserve_usd < res {
        out.push(format!("risk.reserve_usd {} -> {}", g(rc.reserve_usd), g(res)));
        rc.reserve_usd = res;
    }
    if 0.0 <= rc.hedge_reserve_usd && rc.hedge_reserve_usd < res {
        out.push(format!("risk.hedge_reserve_usd {} -> {}", g(rc.hedge_reserve_usd), g(res)));
        rc.hedge_reserve_usd = res;
    }
    if rc.auto_reduce && !get_truthy(limits, "allow_auto_reduce")? {
        rc.auto_reduce = false;
        out.push("risk.auto_reduce true -> false".to_string());
    }
    // 6. dynamic caps (PY-QUIRK: config.md §3.4 — truthiness test, a YAML string "false" is truthy)
    if cfg.dynamic_caps && !get_truthy(limits, "allow_dynamic_caps")? {
        cfg.dynamic_caps = false;
        out.push("sizing.dynamic true -> false".to_string());
    }
    // 7. ALWAYS set (also when dynamic caps are off)
    cfg.hard_cap_usd = max_pos;
    Ok(out)
}

/// main.py:133-145 as one call: load + enforce + the `root` log lines
/// (`CRITICAL "[LIMITS] %s clamped to the hard limit: %s"` per change, then
/// `INFO "[LIMITS] %s checked against %s (%d clamped)"`). `cli_symbol` is the RAW `--symbol` string.
/// On `HardLimitError` it logs `CRITICAL "[LIMITS] %s"` and returns the error (caller exits 2).
/// `LimitsError::Other` (Python traceback, exit 1) is returned without logging.
pub fn apply_and_log(cfg: &mut Config, cli_symbol: &str, env_value: Option<&str>) -> Result<Vec<String>, LimitsError> {
    let p = path(env_value);
    let result = load(&p).and_then(|limits| enforce(cfg, cli_symbol, &limits));
    let changes = match result {
        Ok(c) => c,
        Err(LimitsError::Limit(e)) => {
            crate::log_critical!(names::ROOT, "[LIMITS] %s", e.0.as_str());
            return Err(LimitsError::Limit(e));
        }
        Err(other) => return Err(other),
    };
    for c in &changes {
        crate::log_critical!(names::ROOT, "[LIMITS] %s clamped to the hard limit: %s", cli_symbol, c.as_str());
    }
    crate::log_info!(names::ROOT, "[LIMITS] %s checked against %s (%d clamped)", cli_symbol, path(env_value), changes.len());
    Ok(changes)
}
