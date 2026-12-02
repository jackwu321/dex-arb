//! [G] Status line, MTM helpers, telemetry loop.
//!
//! Spec: engine-3.md §13 (session_pnl, account_delta, premium_bps, `_status_loop` text + formatting
//! hazards + the NO-try quirk), §15.1 (`_telemetry_loop`), C3-6 (stale prices printed); risk-io.md §5.8,
//! §10.2 (`_STATUS_RX` must keep matching); tests.md §2.12. Python: engine.py:553-568, 2586-2656.
//!
//! Status-loop death (INDEX.md §4 hazard 15): Python has no try/except in the loop body. Port faithfully
//! (the task ends on the first error) but ALSO log the error with `log_exception!` before ending, so the
//! shadow log shows why the status lines stopped (documented deviation: one extra ERROR line).

use super::Engine;
use crate::logfmt::names::ENGINE;
use crate::pyfmt::{self, percent_format, truthy, PyArg};
use crate::risk;
use crate::venue::VenueId;
use crate::{log_exception, log_info};
use std::rc::Rc;

/// `f"{x:<spec>}"` for a float via the equivalent `%` conversion (`+.2f`, `+.6g`, `.6g`, `+.1f`, `+.4f`).
fn pct(spec: &str, x: f64) -> String {
    percent_format(spec, &[PyArg::F(x)])
}

/// Runs `telemetry.close()` when the telemetry task ends or is cancelled (Python `finally`).
struct TelemetryCloseGuard(Rc<Engine>);

impl Drop for TelemetryCloseGuard {
    fn drop(&mut self) {
        if let Ok(mut t) = self.0.telemetry.try_borrow_mut() {
            if let Some(t) = t.as_mut() {
                t.close();
            }
        }
    }
}

impl Engine {
    /// `session_pnl()` (engine.py:2595-2604): `Σ(cash + pos*mid) - baseline`, baseline = first value.
    pub fn session_pnl(&self) -> Option<f64> {
        let mut total = 0.0;
        for v in VenueId::ALL {
            let m = self.v(v).book().borrow().mid()?;
            let st = self.st.borrow();
            total += st.v[v.idx()].cash + st.v[v.idx()].position * m;
        }
        let mut st = self.st.borrow_mut();
        let base = *st.mtm_baseline.get_or_insert(total);
        Some(total - base)
    }
    /// `account_delta()` (engine.py:2586-2593). Dashboard only.
    pub fn account_delta(&self) -> Option<f64> {
        let st = self.st.borrow();
        let mut total = 0.0;
        for v in VenueId::ALL {
            let s = &st.v[v.idx()];
            let (Some(eq), Some(start)) = (s.equity, s.start_equity) else { return None };
            total += eq - start;
        }
        Some(total)
    }
    /// The `[status] ...` message (without the log prefix), exactly engine.py:2620-2656. Has side
    /// effects like Python: `_lots_sync()` (when `no_loss_exit and markets_ready`) and the MTM baseline.
    pub fn status_line(&self) -> String {
        let (staleness, no_loss_exit, midline, lower, upper) = {
            let cfg = self.cfg.borrow();
            (cfg.staleness_sec, cfg.no_loss_exit, cfg.midline_bps, cfg.lower_bps, cfg.upper_bps)
        };
        let books: Vec<String> = VenueId::ALL
            .iter()
            .map(|&v| {
                let venue = self.v(v);
                let (bid, ask, fresh) = {
                    let b = venue.book();
                    let b = b.borrow();
                    (b.best_bid(), b.best_ask(), b.is_fresh(staleness))
                };
                let px = |x: Option<f64>| truthy(x).map_or_else(|| "—".to_string(), pyfmt::repr_f64);
                let mut s = format!("{} {}/{}", venue.name(), px(bid), px(ask));
                if !fresh {
                    s.push_str(" STALE");
                }
                if self.venue_limited(v) {
                    s.push_str(if self.limited_tag(v) == "post_only" { " POST-ONLY" } else { " RATE-LTD" });
                }
                if self.st.borrow().venue_down[v.idx()].is_some() {
                    s.push_str(" DOWN");
                }
                s
            })
            .collect();
        let books = books.join(" | ");
        let prem = self.premium_bps();
        let prem_s = prem.map_or_else(|| "—".to_string(), |p| pct("%+.2f", p));
        let (pos, net) = {
            let st = self.st.borrow();
            let pos: Vec<String> = VenueId::ALL.iter().map(|&v| format!("{} {}", self.v(v).name(), pct("%+.6g", st.v[v.idx()].position))).collect();
            (pos.join(" "), 0.0 + st.v[0].position + st.v[1].position)
        };
        let pnl = self.session_pnl();
        let mut rec = match self.recorder_rows.borrow().as_ref() {
            Some(rows) => format!(" | rec {} rows", rows.get()),
            None => String::new(),
        };
        let markets_ready = self.st.borrow().markets_ready;
        let ll_enabled = self.cfg.borrow().lead_lag.enabled;
        if no_loss_exit && markets_ready && !ll_enabled {
            self.lots_sync();
        }
        let lots: Vec<f64> = self.st.borrow().lots.iter().map(|l| l.prem).collect();
        if no_loss_exit && !ll_enabled && !lots.is_empty() {
            let mut lo = lots[0];
            let mut hi = lots[0];
            for &p in &lots[1..] {
                if p < lo {
                    lo = p;
                }
                if p > hi {
                    hi = p;
                }
            }
            rec.push_str(&format!(" | lots {} {} entry {}..{}", lots.len(), pct("%.6g", self.lots_total()), pct("%+.1f", lo), pct("%+.1f", hi)));
        }
        if self.risk_active() {
            let st = self.st.borrow();
            let ds: Vec<String> = VenueId::ALL
                .iter()
                .filter_map(|&v| {
                    let m = st.v[v.idx()].margin.as_ref()?;
                    if m.leg.side == 0 {
                        return None;
                    }
                    Some(format!("{} {}", self.v(v).name(), pyfmt::fmt_pct(risk::leg_distance(&m.leg), 1)))
                })
                .collect();
            if !ds.is_empty() {
                rec.push_str(" | liq ");
                rec.push_str(&ds.join(" "));
            }
        }
        let st = self.st.borrow();
        let line = percent_format(
            "[status] %s | prem %s bps (band %+.2f..%+.2f) | pos %s net %+.6g | trades %d hedges %d | MTM %s expEdge $%.4f fillEdge $%.4f%s%s",
            &[
                PyArg::Str(books),
                PyArg::Str(prem_s),
                PyArg::F(midline - lower),
                PyArg::F(midline + upper),
                PyArg::Str(pos),
                PyArg::F(net),
                PyArg::I(st.trades),
                PyArg::I(st.hedges),
                PyArg::Str(pnl.map_or_else(|| "—".to_string(), |p| format!("${}", pct("%+.4f", p)))),
                PyArg::F(st.total_exp_edge),
                PyArg::F(st.total_fill_edge),
                PyArg::Str(rec),
                PyArg::Str(if st.halted { " *** HALTED ***".to_string() } else { String::new() }),
            ],
        );
        if ll_enabled {
            line + &self.ll_status_suffix()
        } else {
            line
        }
    }
    /// `_status_loop()` (engine.py:2612-2656): `sleep(status_interval_sec)` (not stop-aware), `maybe_resume()`,
    /// INFO status line.
    pub async fn status_loop(self: &Rc<Self>) {
        while !self.stop.is_set() {
            let secs = self.cfg.borrow().status_interval_sec;
            crate::sync::sleep(secs).await;
            // PY-QUIRK: INDEX §4 hazard 15 — no try/except: the first error ends the task.
            // DEVIATION: the error is logged before the task ends (DESIGN.md §12 item 13).
            let body = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                self.maybe_resume(None);
                self.status_line()
            }));
            match body {
                Ok(line) => {
                    log_info!(ENGINE, "%s", line);
                }
                Err(p) => {
                    let msg = p
                        .downcast_ref::<String>()
                        .cloned()
                        .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()))
                        .unwrap_or_else(|| "status loop panicked".to_string());
                    log_exception!(ENGINE, msg, "status loop failed");
                    return;
                }
            }
        }
    }
    /// `_telemetry_loop()` (engine.py:553-568): 1 Hz bbo row when both books fresh; `telemetry.close()` in
    /// the finally path (also when the task is cancelled: use a drop guard).
    pub async fn telemetry_loop(self: &Rc<Self>) {
        let _close = TelemetryCloseGuard(Rc::clone(self));
        while !self.stop.is_set() {
            let staleness = self.cfg.borrow().staleness_sec;
            let eb = self.entropy().book();
            let hb = self.hedge().book();
            {
                let e = eb.borrow();
                let h = hb.borrow();
                if e.is_fresh(staleness) && h.is_fresh(staleness) {
                    if let Some(t) = self.telemetry.borrow_mut().as_mut() {
                        t.bbo(&e, &h, None);
                    }
                }
            }
            self.stop.wait_timeout(1.0).await;
        }
    }
}
