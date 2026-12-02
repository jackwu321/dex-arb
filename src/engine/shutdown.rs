//! [G] Shutdown sequence (engine.py:348-366).
//!
//! Spec: engine-1.md §5.5 + Q-shutdown, engine-3.md §16 + C3-7, risk-io.md §2.4; tests.md §2.6.10
//! (`test_feeds_stop_only_after_executions_and_a_final_hedge`).
//!
//! Order: (stop already set) -> INFO `waiting for %d in-flight execution(s) to settle` + wait <= 20 s
//! (never cancel executions) -> `wait_for(_maybe_hedge(), 10)` (any error or the timeout: WARNING
//! `final hedge on shutdown skipped: %r`; the timeout cancels an in-flight hedge send = drop) ->
//! `feed_stop.set()` -> abort all named tasks and await them -> `close()` each venue -> INFO
//! `shutdown — %d trades, %d hedges, exp edge $%.4f, fill edge $%.4f`.

use super::{Engine, SHUTDOWN_SETTLE_SEC};
use crate::logfmt::names::ENGINE;
use crate::pyfmt::PyArg;
use crate::sync::NamedTask;
use crate::venue::{VenueError, VenueId};
use crate::{log_info, log_warning};
use std::rc::Rc;

impl Engine {
    /// Run the shutdown sequence after `stop` was set.
    pub async fn shutdown(self: &Rc<Self>, tasks: Vec<NamedTask>) {
        // 1. let in-flight executions settle, never cancel them
        let mut pending: Vec<tokio::task::JoinHandle<()>> = {
            let mut ex = self.exec_tasks.borrow_mut();
            ex.retain(|h| !h.is_finished()); // `_exec_tasks.discard` done-callback
            std::mem::take(&mut *ex)
        };
        if !pending.is_empty() {
            log_info!(ENGINE, "waiting for %d in-flight execution(s) to settle", pending.len());
            crate::sync::wait_all_timeout(&mut pending, SHUTDOWN_SETTLE_SEC).await;
        }
        // PY-QUIRK: engine-3 C3-7 — executions still running are not cancelled here (dropping a JoinHandle
        // never cancels); hand them back so `exec_tasks` stays truthful for anyone still looking.
        pending.retain(|h| !h.is_finished());
        self.exec_tasks.borrow_mut().extend(pending);
        // 2. last chance to repair a one-leg before exit (`live` is always true in this port), or flatten
        //    the lead-lag follower position (reduce-only, 10 s budget).
        if self.cfg.borrow().lead_lag.enabled {
            self.ll_shutdown_flatten().await;
        } else {
            match tokio::time::timeout(std::time::Duration::from_secs_f64(10.0), self.maybe_hedge()).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    log_warning!(ENGINE, "final hedge on shutdown skipped: %r", PyArg::Repr(e.py_repr()));
                }
                Err(_) => {
                    // asyncio.wait_for cancelled the hedge (an in-flight send is dropped = cancelled)
                    log_warning!(ENGINE, "final hedge on shutdown skipped: %r", PyArg::Repr(VenueError::timeout().py_repr()));
                }
            }
        }
        // 3. feeds stop only now; then cancel every task and wait for them
        self.feed_stop.set();
        for t in &tasks {
            t.handle.abort();
        }
        for t in tasks {
            let _ = t.handle.await; // gather(..., return_exceptions=True)
        }
        for v in VenueId::ALL {
            let venue = Rc::clone(self.v(v));
            venue.close().await;
        }
        let st = self.st.borrow();
        log_info!(
            ENGINE,
            "shutdown — %d trades, %d hedges, exp edge $%.4f, fill edge $%.4f",
            st.trades,
            st.hedges,
            st.total_exp_edge,
            st.total_fill_edge
        );
    }
}
