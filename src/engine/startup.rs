//! [F] Engine lifecycle: `run`, `_run_inner` startup sequence, task layout, `request_stop`.
//!
//! Spec: engine-1.md §4-§5 (run, startup sequence 5.2-5.3 incl. the exact log lines, task layout table
//! 5.4, shutdown hand-off 5.5), C1-1..C1-5; INDEX.md §2 runtime layout; config.md CC-3 (caps -> 0);
//! risk-io.md §2.4. Python: engine.py:222-346.
//!
//! SHADOW differences (decided, DESIGN.md): `init_signer`, `verify_identity`, `set_leverage` go through
//! `ShadowVenue` (no-ops that log), `creds_complete` is NOT checked (no keys), `start_tasks(live=true)` is
//! still passed (the shadow Lighter wrapper starts only the public book feed), and the mirror task is
//! started after the Python task list (`crate::shadow::start_mirror`).

use super::{Engine, StartupError};
use crate::logfmt::names::ENGINE;
use crate::pyfmt::{percent_format, pow10_neg, PyArg};
use crate::sync::{spawn_named, NamedTask};
use crate::venue::VenueId;
use crate::{log_info, log_warning};
use std::rc::Rc;

/// engine.py:258-262, verbatim (bilingual).
const CREDS_MSG: &str = "live trading needs credentials for both venues in .env (see .env.example); use --record-only to run without them / 实盘需要在 .env 中配置两个交易所的密钥，仅采集数据请用 --record-only";

/// Python `max(a, b)`: `b if b > a else a`.
fn py_max(a: f64, b: f64) -> f64 {
    if b > a {
        b
    } else {
        a
    }
}

impl Engine {
    /// `request_stop()` (engine.py:222-225): sets `stop`, `_update_evt`, `_reconcile_evt` (NOT `feed_stop`).
    pub fn request_stop(&self) {
        self.stop.set();
        self.update_evt.set();
        self.reconcile_evt.set();
    }

    /// `run()` (engine.py:229-237): `_run_inner()` (the HTTP client already exists; see main).
    pub async fn run(self: &Rc<Self>) -> Result<(), StartupError> {
        self.run_inner().await
    }

    /// `_run_inner` (engine.py:247-366) in exact order:
    /// load_market x2 (concurrently) -> `markets_ready` -> (LIVE) creds check -> init_signer E, H ->
    /// pair constants -> `pair ...` INFO -> `LIVE — ...` WARNING (SHADOW: `SHADOW — ...`) -> verify/set_leverage per venue ->
    /// strict reconcile -> `starting positions:` INFO -> `_lots_init` -> `DYNAMIC CAPS` WARNING + caps 0 ->
    /// tasks (creation order = first-run order) -> `stop.wait()` -> `self.shutdown(tasks)`.
    pub async fn run_inner(self: &Rc<Self>) -> Result<(), StartupError> {
        // `await asyncio.gather(entropy.load_market(), hedge.load_market())`
        let (e, h) = (Rc::clone(self.entropy()), Rc::clone(self.hedge()));
        // DEVIATION: DESIGN §12.14 — both loads run to completion; the Entropy error wins if both fail.
        let (re, rh) = tokio::join!(e.load_market(), h.load_market());
        re?;
        rh?;
        self.st.borrow_mut().markets_ready = true;

        // live = not record_only = True
        if !self.mode.is_shadow() && !self.cfg.borrow().creds_complete() {
            return Err(StartupError::Runtime(CREDS_MSG.to_string()));
        }
        // SHADOW: ShadowVenue::init_signer is a no-op (no keys, no Go signer).
        e.init_signer()?;
        h.init_signer()?;
        // `if hedge.kind == "hl": share_nonces_with` and the shared-account guard: NOT USED BY the default setup (Lighter).

        self.set_pair_constants();
        let ll_enabled = self.cfg.borrow().lead_lag.enabled;
        if ll_enabled {
            self.ll_init().await;
        }
        self.check_startup_fee_guard().await;

        if self.mode.is_shadow() {
            // DEVIATION: DESIGN §12.23 — the shadow never sends an order; its own banner instead of LIVE's.
            log_warning!(ENGINE, "SHADOW — no real orders will be sent");
        } else {
            log_warning!(ENGINE, "LIVE — real orders will be sent (use --record-only for credential-less data collection)");
        }
        let (leverage, single_leg, no_loss_exit, dynamic_caps, weights_file) = {
            let cfg = self.cfg.borrow();
            (cfg.leverage, cfg.single_leg.enabled, cfg.no_loss_exit, cfg.dynamic_caps, cfg.weights_file.clone())
        };
        if single_leg {
            // DEVIATION: single-leg mode is not ported (DESIGN §12.16); refuse instead of trading the
            // arb path under a single-leg config.
            return Err(StartupError::Runtime("single-leg mode is not ported to the Rust engine".to_string()));
        }
        if self.preflight.get() {
            // Rust-only pre-flight: identity checks and a strict position read, then exit. No set_leverage
            // (a Lighter nonce), no account stream, no order, no file write.
            for id in VenueId::ALL {
                Rc::clone(self.v(id)).verify_identity().await?;
            }
            self.reconcile_positions(false, true).await?;
            let st = self.st.borrow();
            log_warning!(
                ENGINE,
                "[PREFLIGHT] OK: signers ready, identities verified, positions %s=%+.6g %s=%+.6g — exiting, nothing sent",
                self.v(VenueId::Entropy).name(),
                st.v[0].position,
                self.v(VenueId::Hedge).name(),
                st.v[1].position
            );
            return Ok(());
        }
        for id in VenueId::ALL {
            let v = Rc::clone(self.v(id));
            v.verify_identity().await?;
            // SHADOW: ShadowVenue::set_leverage only logs (never an exchange write).
            v.set_leverage(leverage.max(0) as u32).await?;
        }
        self.reconcile_positions(false, true).await?;
        let (pos_text, net) = {
            let st = self.st.borrow();
            let parts: Vec<String> = VenueId::ALL
                .iter()
                .map(|id| percent_format("%s=%+.6g", &[PyArg::from(self.v(*id).name()), PyArg::F(st.v[id.idx()].position)]))
                .collect();
            (parts.join(" "), 0.0 + st.v[0].position + st.v[1].position)
        };
        log_info!(ENGINE, "starting positions: %s (net %+.6g)", pos_text, net);
        if no_loss_exit && !ll_enabled {
            self.lots_init().await;
        }
        if dynamic_caps {
            log_warning!(
                ENGINE,
                "DYNAMIC CAPS: max_position_usd ignored; cap = weight x min(venue equity - buffer) x leverage from %s",
                weights_file
            );
            let mut st = self.st.borrow_mut();
            st.v[0].cap_usd = 0.0; // until the first balance poll
            st.v[1].cap_usd = 0.0;
        }

        if !ll_enabled && net.abs() > self.net_tol() {
            self.reconcile_evt.set(); // 11-13 review: do not sit on a naked leg for a whole reconcile interval
        }
        let tasks = self.start_tasks();
        self.stop.wait().await;
        self.shutdown(tasks).await;
        Ok(())
    }

    /// engine.py:272-277: `_step = 10 ** -min(e.size_decimals, h.size_decimals)` (pyfmt::pow10_neg),
    /// `_min_base = max(e.min_base, h.min_base, step)`, `_min_notional = max(cfg.min_order_notional,
    /// e.min_quote, h.min_quote)`; then the `pair ENTROPY(%s)-%s(%s): midline=%+.2fbps band=[-%.2f, +%.2f]
    /// fees=%.2f+%.2f step=%g min_ntl=$%g` INFO line.
    pub fn set_pair_constants(&self) {
        let (e, h) = (self.entropy(), self.hedge());
        let sd = e.size_decimals().min(h.size_decimals());
        let step = pow10_neg(sd as i32);
        let min_base = py_max(py_max(e.min_base(), h.min_base()), step);
        let (min_order, midline, lower, upper) = {
            let cfg = self.cfg.borrow();
            (cfg.min_order_notional, cfg.midline_bps, cfg.lower_bps, cfg.upper_bps)
        };
        let min_notional = py_max(py_max(min_order, e.min_quote()), h.min_quote());
        {
            let mut st = self.st.borrow_mut();
            st.step = step;
            st.min_base = min_base;
            st.min_notional = min_notional;
        }
        log_info!(
            ENGINE,
            "pair %s(%s)-%s(%s): midline=%+.2fbps band=[-%.2f, +%.2f] fees=%.2f+%.2f step=%g min_ntl=$%g",
            e.name(),
            e.symbol(),
            h.name(),
            h.symbol(),
            midline,
            lower,
            upper,
            e.fee_bps(),
            h.fee_bps(),
            step,
            min_notional
        );
    }

    /// Startup live fee guard (both strategies): compare each venue's configured `taker_fee_bps`
    /// against its live effective taker fee (e.g. HL `xyz` `growthMode` / `deployerFeeScale`).
    /// Controlled by `entropy.fee_guard`:
    /// * `auto` (default): block new opens on `dex: xyz`, warn-only on other dexes (e.g. `io` rebates)
    /// * `block`: always block new opens on any dex
    /// * `warn`: log warning only, never block opens
    /// * `off`: skip the check completely
    /// Closes/exits remain allowed when blocked. Errors from the live lookup warn only.
    pub async fn check_startup_fee_guard(&self) {
        let mode = self.cfg.borrow().fee_guard;
        if mode == crate::config::FeeGuardMode::Off {
            return;
        }
        for id in VenueId::ALL {
            let v = Rc::clone(self.v(id));
            let configured = v.fee_bps();
            let hl_dex = {
                let cfg = self.cfg.borrow();
                match id {
                    VenueId::Entropy => cfg.entropy.hl_dex.clone(),
                    VenueId::Hedge => cfg.hedge.hl_dex.clone(),
                }
            };
            match v.fetch_live_taker_fee_bps().await {
                Ok(Some(live_bps)) => {
                    if configured + 1e-6 < live_bps {
                        if mode.should_block(&hl_dex) {
                            self.st.borrow_mut().fee_guard_block_opens = true;
                            log_warning!(
                                ENGINE,
                                "[FEE-GUARD] %s(%s) configured taker_fee_bps=%.2f < live %.2f bps (dex=%s, fee_guard=%s) — refusing NEW OPENS (closes still allowed)",
                                v.name(),
                                v.symbol(),
                                configured,
                                live_bps,
                                hl_dex,
                                mode.as_str()
                            );
                        } else {
                            log_warning!(
                                ENGINE,
                                "[FEE-GUARD] %s(%s) configured taker_fee_bps=%.2f < live %.2f bps (dex=%s, fee_guard=%s) — warning only (opens still allowed)",
                                v.name(),
                                v.symbol(),
                                configured,
                                live_bps,
                                hl_dex,
                                mode.as_str()
                            );
                        }
                    } else {
                        log_info!(
                            ENGINE,
                            "[FEE-GUARD] %s(%s) fee check ok: configured=%.2f bps >= live=%.2f bps (dex=%s, fee_guard=%s)",
                            v.name(),
                            v.symbol(),
                            configured,
                            live_bps,
                            hl_dex,
                            mode.as_str()
                        );
                    }
                }
                Ok(None) => {}
                Err(e) => {
                    log_warning!(
                        ENGINE,
                        "[FEE-GUARD] %s(%s) live fee check failed (%s) — continuing with configured=%.2f bps",
                        v.name(),
                        v.symbol(),
                        e.py_repr(),
                        configured
                    );
                }
            }
        }
    }

    /// Task layout (engine-1.md §5.4), creation order: venue feed tasks (entropy, hedge), recorder,
    /// telemetry (also creates `self.telemetry`), strategy, midline, balances, keepalive, status, reconcile;
    /// then (SHADOW) the mirror. Returns the named tasks for shutdown.
    pub fn start_tasks(self: &Rc<Self>) -> Vec<NamedTask> {
        let mut tasks: Vec<NamedTask> = Vec::new();
        // feeds (books, Lighter settlements) stop only after in-flight executions and a last hedge
        // (`feed_stop` is pre-created in `Engine::new`; Python creates it here — nothing sets it earlier)
        for id in VenueId::ALL {
            tasks.extend(self.v(id).start_tasks(Rc::clone(&self.feed_stop), self.notify_fn(), true));
        }
        let (recorder_enabled, staleness, symbol, midline_refresh_sec, window_h) = {
            let cfg = self.cfg.borrow();
            (cfg.recorder_enabled, cfg.staleness_sec, cfg.symbol.clone(), cfg.midline_refresh_sec, cfg.midline_window_h)
        };
        if recorder_enabled {
            let rec = crate::recorder::MinuteRecorder::new(
                self.paths.recorder_csv.clone(),
                self.entropy().book(),
                self.hedge().book(),
                staleness,
            );
            *self.recorder_rows.borrow_mut() = Some(Rc::clone(&rec.rows_written));
            tasks.push(spawn_named("recorder", rec.run(Rc::clone(&self.stop))));
        }
        *self.telemetry.borrow_mut() = Some(crate::telemetry::Telemetry::new(&self.paths.telemetry_dir, &symbol));
        let eng = Rc::clone(self);
        tasks.push(spawn_named("telemetry", async move { eng.telemetry_loop().await }));
        let eng = Rc::clone(self);
        tasks.push(spawn_named("strategy", async move { eng.strategy_loop().await }));
        if self.cfg.borrow().lead_lag.enabled {
            log_warning!(ENGINE, "[LL] midline band task not started (lead-lag does not use the midline)");
        } else {
            let eng = Rc::clone(self);
            tasks.push(spawn_named("midline", async move { eng.midline_loop().await }));
        }
        let eng = Rc::clone(self);
        tasks.push(spawn_named("balances", async move { eng.balance_loop().await }));
        let eng = Rc::clone(self);
        tasks.push(spawn_named("keepalive", async move { eng.http_keepalive_loop().await }));
        let eng = Rc::clone(self);
        tasks.push(spawn_named("status", async move { eng.status_loop().await }));
        let eng = Rc::clone(self);
        tasks.push(spawn_named("reconcile", async move { eng.reconcile_loop().await }));
        if midline_refresh_sec > 0.0 && recorder_enabled && window_h <= 0.0 {
            // DEVIATION: the csv-based midline task (`_midline_loop_csv`) is not ported (not used by the default setup).
            log_warning!(ENGINE, "midline-csv task is not ported to the Rust engine: midline stays at the configured value");
        }
        let mirror = self.mirror_cfg.borrow().clone();
        if let Some(mc) = mirror {
            tasks.push(crate::shadow::start_mirror(self, mc));
        }
        // SHADOW only (`harness` is always None in LIVE): live-log backfill (the live midline is applied
        // here, before any task above has run) + the `live-log` tail task (DESIGN §12.24).
        if self.mode.is_shadow() {
            if let Some(t) = crate::shadow::start_harness(self) {
                tasks.push(t);
            }
        }
        tasks
    }
}
