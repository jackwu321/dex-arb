//! [H] SHADOW mode: the simulated venue wrapper and the MIRROR task.
//!
//! P0 rules (DESIGN.md "Shadow mode"): no exchange write of any kind, no keys, no `.env`, writes only under
//! `--log-dir`. `ShadowVenue` wraps a REAL venue (same feeds, same public reads, same `px_round`) and
//! intercepts every write:
//!
//! | trait method | SHADOW behaviour |
//! |---|---|
//! | `load_market`, `book`, metadata, `px_round`, `fetch_position`, `fetch_margin`, `fetch_equity`, `entry_px`, `warm_http` | forwarded (public reads by address / account index); with `--sim-equity-usd` the margin/equity collateral is replaced by the virtual amount |
//! | `init_signer` | no-op, `Ok` (no key is ever read) |
//! | `verify_identity` | no-op, `Ok` |
//! | `set_leverage` | INFO `[SIM] %s would set leverage %dx isolated` (logger `shadow`), `Ok` |
//! | `start_tasks` | `inner.start_tasks(stop, notify, live = false)` — public book feed only, never the authenticated Lighter account stream |
//! | `ready_to_trade` | `true` (CH-2; the Lighter ~0.3-1 s auth-refresh gap every ~8 min is not modelled) |
//! | `send_taker` | [`simulate_ioc`] against the book as it is at the END of the optional simulated latency |
//! | `add_isolated_margin` | WARNING `[SIM] %s would TOPUP +$%.2f` (logger `shadow`), `Ok` (engine still stamps `_topup_ts` and replaces `v.margin`, risk-io.md §5.5) |
//! | `late_settlement` | `None` (simulated sends are never unresolved) |
//! | `close` | forwarded |
//!
//! MIRROR (keeps the shadow honest): every `interval_sec` (30) and `after_trade_delay_sec` (6) after the
//! live bot appends a row to its trades CSV (size/mtime poll every `watch_poll_sec`), read BOTH positions
//! (the same public `fetch_position` reads) and the live `lots-<SYM>.json` (read-only), then apply them in
//! ONE synchronous span — only if no execution is in flight (`exec_tasks` empty), both venue locks are
//! `lock_free()`, and `exec_seq` did not change while reading; otherwise retry after `retry_sec`.
//! Applying: `position = chain` (and `cash -= delta*mid` like a reconcile adoption), lots/side from the
//! live file (if readable; same conversions as `_lots_init`), clear `reconcile_pending` for both venues
//! (local now equals chain), save the shadow lots file, INFO `[MIRROR] ...` (logger `shadow`).
//!
//! RECONCILE in SHADOW (DESIGN §12.22): every non-strict `_reconcile_positions` pass (the 30 s tick and
//! the pass 5.5 s after an execution) runs [`Engine::shadow_reconcile_pass`] instead of the chain/local
//! comparison: the same per-venue tasks, venue locks, grace/probe filter and outage bookkeeping as Python,
//! but the reads feed the mirror apply above (reason `reconcile`) instead of an adoption. No
//! `reconcile: chain` WARNING, no Lighter confirmation window, no hedge of a chain/simulation difference.
//!
//! LIVE-LOG HARNESS (DESIGN §12.24, NOTES/shadow-harness.md): [`Harness`] tails the live
//! `console-<SYM>.log` (read-only, file offset, rotation/truncation, partial last line, backwards backfill).
//! * Midline mirror (default ON, `--no-mirror-midline`): the live bot's current midline is the newest
//!   value of its log (`[MIDLINE] a -> b bps`, `refreshed`/`drift`/`dual` variants, the startup `pair ...
//!   midline=` line). It is applied as Python applies a refresh (`cfg.midline_bps`, `_armed` reset,
//!   `_midline_ready`, `_update_evt`) with INFO `[MIRROR] midline <old> -> <new> (live)`. The shadow's own
//!   refresh keeps running but only logs `[MIDLINE-OWN] ...` while a live value is followed.
//! * Mirror guard (default ON in the binary, `--no-mirror-guard`): a mirror is skipped while the live bot
//!   is mid-execution (`[ARB]` without `[SETTLED]`, `[SETTLED]` without its trades row, `[HEDGE]` send
//!   without `[HEDGE SETTLED]`/error, `[RISK] REDUCE`), while its newest trades row is < 3 s old, or when
//!   the freshly read live net exceeds `_net_tol()`; retried every 2 s, applied anyway after 15 retries.

use crate::book::{OrderBook, SharedBook};
use crate::config::Config;
use crate::engine::lots::{parse_lots_json, LotsFile};
use crate::engine::{Engine, EngineState, Lot, PyResult, RECONCILE_GRACE_SEC};
use crate::logfmt::names;
use crate::pyfmt::{pow10, round_half_even};
use crate::sync::{Event, NamedTask};
use crate::venue::{MarginSnap, NotifyFn, SendResult, TerminalInfo, Venue, VenueError, VenueId, VenueKind};
use crate::{log_debug, log_info, log_warning};
use async_trait::async_trait;
use std::cell::Cell;
use std::path::PathBuf;
use std::rc::Rc;

/// Simulated order latency per venue (seconds; 0 = book walked immediately). CLI `--sim-latency-*-ms`
/// and `--sim-feed-comp` (which adds the venue's measured `OrderBook::lag_sec` so ShadowVenue walks
/// the book a real order meets after feed delay + order latency).
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct SimParams {
    pub latency_entropy_sec: f64,
    pub latency_hedge_sec: f64,
    /// When true, add the venue's measured `OrderBook::lag_sec` (clamped to `[0, 5s]`) to the
    /// configured simulated order latency before walking the book.
    pub feed_age_comp: bool,
    /// Virtual collateral (USD) per venue. When set, `fetch_margin` / `fetch_equity` report this
    /// `free` / `equity` instead of the real (dummy) account's, so margin-based sizing and the risk gate
    /// do not block a shadow run whose query address holds ~no funds. Position caps
    /// (`max_position_usd`, hard limits) still bound the simulated exposure. CLI `--sim-equity-usd`
    /// (env fallback `SHADOW_VIRTUAL_EQUITY_USD`).
    pub virtual_equity_usd: Option<f64>,
}

/// Walk the CURRENT opposite book up to `limit_px` and `qty` (Python `send_taker` semantics, simulated):
/// * buy walks asks with `px <= limit_px`, sell walks bids with `px >= limit_px`, best first;
/// * HL (IOC limit): any fill -> `status "filled"` (partial included), none -> `"canceled"`;
/// * Lighter (MARKET IOC, qty quantised `round_ties_even(qty*10^sz_dec)`): full -> `"filled"`; partial or
///   none with deeper levels beyond the limit -> `"canceled-too-much-slippage"`; side exhausted ->
///   `"canceled-not-enough-liquidity"`; `coi` = a simulated counter (ms-based like Python);
/// * `avg_px` = VWAP of the fill (None when nothing filled); `err` None; `unresolved` false.
///   `reduce_only` is not modelled (the engine owns positions).
pub fn simulate_ioc(book: &OrderBook, kind: VenueKind, is_buy: bool, qty: f64, limit_px: f64, size_decimals: u32, coi: Option<i64>) -> SendResult {
    let target = match kind {
        VenueKind::Hl => qty,
        VenueKind::Lighter => {
            // venue_lighter.py:364 `base_amount = int(round(qty * 10 ** size_decimals))`; the stream reports
            // the filled base as a decimal string = base_amount / 10**size_decimals.
            let f = pow10(size_decimals as i32);
            round_half_even(qty * f) / f
        }
    };
    let levels = if is_buy { book.sorted_asks() } else { book.sorted_bids() };
    let mut rem = target;
    let mut fb = 0.0_f64;
    let mut fq = 0.0_f64;
    let mut beyond_limit = false;
    let mut full = target <= 0.0;
    if !full {
        for (px, sz) in levels {
            let within = if is_buy { px <= limit_px } else { px >= limit_px };
            if !within {
                beyond_limit = true;
                break;
            }
            if sz <= 0.0 {
                continue;
            }
            let take = if sz < rem { sz } else { rem };
            fb += take;
            fq += take * px;
            rem -= take;
            if rem <= target * 1e-12 {
                full = true;
                break;
            }
        }
    }
    let mut avg_den = fb;
    if full && target > 0.0 {
        // exact size, not an accumulated float sum
        fb = target;
        avg_den = target;
    } else if fb > 0.0 {
        // A partial fill is reported by the exchange as a decimal string on the size grid (HL
        // `filled.totalSz`, venue_hl.py:354-356; Lighter `filled_base_amount`, venue_lighter.py:104) and
        // Python books `float(...)` of it: k / 10**size_decimals (correctly rounded), not the float sum of
        // the level sizes (0.1 + 0.2 = 0.30000000000000004 vs float("0.3")).
        let f = pow10(size_decimals as i32);
        fb = round_half_even(fb * f) / f;
    }
    let status = match kind {
        VenueKind::Hl => {
            if fb > 0.0 {
                "filled"
            } else {
                "canceled"
            }
        }
        VenueKind::Lighter => {
            if full && target > 0.0 {
                "filled"
            } else if beyond_limit {
                "canceled-too-much-slippage"
            } else {
                "canceled-not-enough-liquidity"
            }
        }
    };
    SendResult {
        status: status.to_string(),
        filled_base: fb,
        // VWAP of the walked levels (the exchange computes its own average; not modelled bit-exactly)
        avg_px: if fb > 0.0 && avg_den > 0.0 { Some(fq / avg_den) } else { None },
        err: None,
        unresolved: false,
        coi: match kind {
            VenueKind::Lighter => coi,
            VenueKind::Hl => None,
        },
    }
}

/// A real venue wrapped for SHADOW mode (see module table).
pub struct ShadowVenue {
    inner: Rc<dyn Venue>,
    sim: SimParams,
    sim_coi: Cell<i64>,
}

impl ShadowVenue {
    pub fn wrap(inner: Rc<dyn Venue>, sim: SimParams) -> Rc<dyn Venue> {
        Rc::new(ShadowVenue { inner, sim, sim_coi: Cell::new(0) })
    }
    /// The wrapped real venue.
    pub fn inner(&self) -> &Rc<dyn Venue> {
        &self.inner
    }
    /// venue_lighter.py:203 + 328-330: `_coi = int(time.time()*1000)` at start, `+1` per send.
    fn next_coi(&self) -> i64 {
        let mut c = self.sim_coi.get();
        if c == 0 {
            c = (crate::clock::now() * 1000.0) as i64;
        }
        c += 1;
        self.sim_coi.set(c);
        c
    }
}

#[async_trait(?Send)]
impl Venue for ShadowVenue {
    fn id(&self) -> VenueId {
        self.inner.id()
    }
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn kind(&self) -> VenueKind {
        self.inner.kind()
    }
    fn symbol(&self) -> &str {
        self.inner.symbol()
    }
    fn fee_bps(&self) -> f64 {
        self.inner.fee_bps()
    }
    fn maker_fee_bps(&self) -> f64 {
        self.inner.maker_fee_bps()
    }
    fn orders_per_min(&self) -> u32 {
        self.inner.orders_per_min()
    }
    fn conf_cap_usd(&self) -> f64 {
        self.inner.conf_cap_usd()
    }
    fn size_decimals(&self) -> u32 {
        self.inner.size_decimals()
    }
    fn min_base(&self) -> f64 {
        self.inner.min_base()
    }
    fn min_quote(&self) -> f64 {
        self.inner.min_quote()
    }
    fn book(&self) -> SharedBook {
        self.inner.book()
    }
    async fn load_market(&self) -> Result<(), VenueError> {
        self.inner.load_market().await
    }
    async fn fetch_live_taker_fee_bps(&self) -> Result<Option<f64>, VenueError> {
        self.inner.fetch_live_taker_fee_bps().await
    }
    fn init_signer(&self) -> Result<(), VenueError> {
        // never loads a key or the Go signer
        Ok(())
    }
    async fn verify_identity(&self) -> Result<(), VenueError> {
        Ok(())
    }
    async fn set_leverage(&self, lev: u32) -> Result<(), VenueError> {
        // EXCHANGE WRITE in LIVE (Lighter consumes a nonce on the shared key): never forwarded.
        log_info!(names::SHADOW, "[SIM] %s would set leverage %dx isolated", self.inner.name(), lev);
        Ok(())
    }
    fn leverage_pending(&self) -> Option<u32> {
        None
    }
    fn start_tasks(&self, feed_stop: Rc<Event>, notify: NotifyFn, live: bool) -> Vec<NamedTask> {
        // public book feed only, never the authenticated Lighter account stream
        let _ = live;
        self.inner.start_tasks(feed_stop, notify, false)
    }
    fn ready_to_trade(&self) -> bool {
        // venue-hl CH-2: a keyless shadow must report ready or gate G2 blocks forever.
        true
    }
    fn px_round(&self, px: f64, round_up: bool) -> f64 {
        self.inner.px_round(px, round_up)
    }
    async fn send_taker(&self, is_buy: bool, qty: f64, limit_px: f64, reduce_only: bool) -> Result<SendResult, VenueError> {
        let base_lat = match self.inner.id() {
            VenueId::Entropy => self.sim.latency_entropy_sec,
            VenueId::Hedge => self.sim.latency_hedge_sec,
        };
        let feed_comp = if self.sim.feed_age_comp {
            self.inner.book().borrow().lag_sec.clamp(0.0, 5.0)
        } else {
            0.0
        };
        let lat = base_lat + feed_comp;
        let kind = self.inner.kind();
        // venue_lighter.py:328-330: the client order index is taken when the order is SENT
        let coi = match kind {
            VenueKind::Lighter => Some(self.next_coi()),
            VenueKind::Hl => None,
        };
        // The simulated round trip. The caller (`_execute` / `_hedge` / chase / close gap) is suspended here
        // exactly as on a real send: it still holds the venue locks (scan gate G7 `busy`), the execution
        // task is still in `exec_tasks` (mirror idle check), and the cooldown anchor `last_trade_ts` is
        // stamped by `_execute` only after the fills are booked.
        if lat > 0.0 {
            crate::sync::sleep(lat).await;
        }
        // The book as it is at the END of the latency (where a real IOC meets the book), read in one
        // synchronous span (borrow dropped before anything else) — never the book at send time.
        let res = {
            let book = self.inner.book();
            let b = book.borrow();
            simulate_ioc(&b, kind, is_buy, qty, limit_px, self.inner.size_decimals(), coi)
        };
        log_info!(
            names::SHADOW,
            "[SIM] %s %s %.6g limit %s%s -> %s filled %.6g avg %s coi %s",
            self.inner.name(),
            if is_buy { "BUY" } else { "SELL" },
            qty,
            limit_px,
            if reduce_only { " reduce-only" } else { "" },
            res.status.as_str(),
            res.filled_base,
            res.avg_px,
            res.coi
        );
        Ok(res)
    }
    async fn fetch_position(&self) -> Result<f64, VenueError> {
        self.inner.fetch_position().await
    }
    async fn fetch_margin(&self) -> Result<Option<MarginSnap>, VenueError> {
        let snap = self.inner.fetch_margin().await?;
        Ok(match (snap, self.sim.virtual_equity_usd) {
            // keep the real snapshot's leg (mmr, liq fee); only the collateral is virtual
            (Some(m), Some(eq)) => Some(MarginSnap { free: eq, equity: eq, ..m }),
            (snap, _) => snap,
        })
    }
    async fn fetch_equity(&self) -> Result<Option<(f64, Option<f64>)>, VenueError> {
        match self.sim.virtual_equity_usd {
            Some(eq) => Ok(Some((eq, Some(eq)))),
            None => self.inner.fetch_equity().await,
        }
    }
    async fn add_isolated_margin(&self, usd: f64) -> Result<(), VenueError> {
        // MONEY MOVEMENT in LIVE: never forwarded. The engine still stamps `_topup_ts` and replaces
        // `v.margin` exactly as after a real top-up (risk-io §5.5 shadow note).
        log_warning!(names::SHADOW, "[SIM] %s would TOPUP +$%.2f", self.inner.name(), usd);
        Ok(())
    }
    async fn entry_px(&self) -> Result<Option<f64>, VenueError> {
        self.inner.entry_px().await
    }
    fn late_settlement(&self, coi: i64) -> Option<TerminalInfo> {
        let _ = coi;
        None
    }
    async fn warm_http(&self) {
        self.inner.warm_http().await
    }
    async fn close(&self) {
        self.inner.close().await
    }
}

/// Mirror timing and inputs.
#[derive(Debug, Clone, PartialEq)]
pub struct MirrorConfig {
    /// periodic mirror (30 s)
    pub interval_sec: f64,
    /// delay after a live trades-CSV append (6 s: Lighter REST lag)
    pub after_trade_delay_sec: f64,
    /// size/mtime poll period of the live trades CSV
    pub watch_poll_sec: f64,
    /// retry delay when the shadow is busy
    pub retry_sec: f64,
    /// give up a pending mirror after this many busy retries (the next trigger takes over)
    pub max_retries: u32,
    pub live_trades_csv: PathBuf,
    pub live_lots_json: PathBuf,
    /// Skip a mirror while the LIVE bot is mid-execution ([`LiveGuard`]). `new` leaves it off; the binary
    /// turns it on (`main.rs`, unless `--no-mirror-guard`).
    pub live_guard: Option<LiveGuard>,
}

impl MirrorConfig {
    pub fn new(live_trades_csv: PathBuf, live_lots_json: PathBuf) -> Self {
        MirrorConfig {
            interval_sec: 30.0,
            after_trade_delay_sec: 6.0,
            watch_poll_sec: 0.5,
            retry_sec: 1.0,
            max_retries: 30,
            live_trades_csv,
            live_lots_json,
            live_guard: None,
        }
    }
}

/// Mirror guard against half-settled LIVE trades (DESIGN §12.24): skip while the live bot is mid-execution,
/// retry every `retry_sec`, apply anyway after `max_retries` skips.
#[derive(Debug, Clone, PartialEq)]
pub struct LiveGuard {
    /// retry delay after a skip (2 s)
    pub retry_sec: f64,
    /// skips before the mirror is applied anyway (15)
    pub max_retries: u32,
    /// the newest live trades row is "in flight" while younger than this (3 s)
    pub fresh_row_sec: f64,
}

impl Default for LiveGuard {
    fn default() -> Self {
        LiveGuard { retry_sec: 2.0, max_retries: 15, fresh_row_sec: 3.0 }
    }
}

/// Why a mirror runs (logged).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MirrorReason {
    Periodic,
    LiveTrade,
    /// a SHADOW reconcile pass ([`Engine::shadow_reconcile_pass`])
    Reconcile,
}

impl MirrorReason {
    pub fn as_str(self) -> &'static str {
        match self {
            MirrorReason::Periodic => "periodic",
            MirrorReason::LiveTrade => "live trade",
            MirrorReason::Reconcile => "reconcile",
        }
    }
}

/// Values read for one mirror.
#[derive(Debug, Clone, PartialEq)]
pub struct MirrorSnapshot {
    pub reason: MirrorReason,
    /// `[entropy, hedge]` exchange positions
    pub positions: [f64; 2],
    /// live lots (None when unreadable: positions are still applied)
    pub lots: Option<LotsFile>,
    /// `st.exec_seq` when the reads started
    pub seq_at_start: u64,
}

/// Result of [`Engine::mirror_apply`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MirrorOutcome {
    Applied,
    /// an execution is in flight or a venue lock is not free
    Busy,
    /// `exec_seq` changed while reading
    Raced,
}

/// Detects appends to the live trades CSV (size or mtime grew).
#[derive(Debug, Clone, PartialEq)]
pub struct TradesCsvWatcher {
    pub path: PathBuf,
    pub last_len: Option<u64>,
}

impl TradesCsvWatcher {
    pub fn new(path: PathBuf) -> Self {
        TradesCsvWatcher { path, last_len: None }
    }
    /// True when the file changed size since the last poll (first poll only records the size; a missing
    /// file counts as size 0, so its creation is detected; a truncation to 0 is not a trade).
    pub fn poll(&mut self) -> bool {
        let len = std::fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0);
        let prev = self.last_len.replace(len);
        match prev {
            None => false,
            Some(p) => len != p && len > 0,
        }
    }
}

/// Read the live lots file (read-only) with `_lots_init`'s conversions. None when missing/unreadable.
fn read_live_lots(path: &std::path::Path) -> Option<LotsFile> {
    let text = match std::fs::read_to_string(path) {
        Ok(t) => t,
        Err(e) => {
            log_debug!(names::SHADOW, "[MIRROR] live lots %s unreadable: %s", path.display().to_string(), e.to_string());
            return None;
        }
    };
    match parse_lots_json(&text) {
        Ok(lf) => Some(lf),
        Err(e) => {
            log_debug!(names::SHADOW, "[MIRROR] live lots %s unreadable: %s", path.display().to_string(), e);
            None
        }
    }
}

/// Read the exchange positions and the live lots file (no engine state touched).
pub async fn take_snapshot(eng: &Engine, reason: MirrorReason, cfg: &MirrorConfig) -> Result<MirrorSnapshot, VenueError> {
    let seq_at_start = eng.st.borrow().exec_seq;
    // the same public reads as reconcile, concurrently (Entropy, Hedge order)
    let (e, h) = tokio::join!(eng.entropy().fetch_position(), eng.hedge().fetch_position());
    let positions = [e?, h?];
    // lots after positions: the live bot rewrites the lots file right after its fills
    let lots = read_live_lots(&cfg.live_lots_json);
    Ok(MirrorSnapshot { reason, positions, lots, seq_at_start })
}

fn lots_sum(lots: &[Lot]) -> f64 {
    // `_lots_total()`: `sum(l[0] for l in self._lots)` (CPython 3.12 compensated float sum)
    crate::pyfmt::py_sum(lots.iter().map(|l| l.qty))
}

impl Engine {
    /// SHADOW replacement of a NON-strict `_reconcile_positions(hedge)` pass (DESIGN §12.22).
    ///
    /// Same as Python up to the read: the venue filter (grace `<= 5.0`, DOWN-venue probe throttle), one new
    /// task per venue (`gather`), each taking its venue lock with the SUSPENDING acquire, re-checking the
    /// grace period, applying late settlements (none in SHADOW), reading `fetch_position`, and doing the
    /// outage bookkeeping (`position fetch failed` / `API unreachable` / `API recovered`, which gate
    /// trading exactly as in LIVE). Then, instead of comparing with the simulated position:
    /// * mirror configured and BOTH positions read: apply them with the live lots file through
    ///   [`Engine::mirror_apply`] (no execution in flight, both locks free, `exec_seq` unchanged since the
    ///   pass started; otherwise skipped, DEBUG). No `_maybe_hedge`: the positions are now the live bot's.
    ///   With the live guard ([`LiveGuard`], DESIGN §12.24) a read taken while the LIVE bot is mid-execution
    ///   is not applied: `[MIRROR] skipped: ...` (once per episode) and the mirror task retries 2 s later.
    /// * otherwise (`--no-mirror`, a venue skipped or unreadable, busy/raced): the simulated positions are
    ///   kept and `_maybe_hedge()` runs on them when `hedge`, as Python does after every pass.
    pub async fn shadow_reconcile_pass(self: &Rc<Self>, hedge: bool) -> PyResult<()> {
        let seq_at_start = self.st.borrow().exec_seq;
        let vs = self.reconcile_targets(crate::clock::now());
        if vs.is_empty() {
            return Ok(()); // as Python: no _maybe_hedge when every venue is in grace
        }
        let got = self
            .gather_venues(&vs, |me, v| async move {
                let _guard = me.lock(v).acquire().await; // SUSPENDS behind an execution
                let now = crate::clock::now();
                if now - me.st.borrow().v[v.idx()].last_traded_ts <= RECONCILE_GRACE_SEC {
                    return Ok(None); // traded while waiting for the lock
                }
                me.apply_late_settlements(v, now);
                let venue = Rc::clone(me.v(v));
                match venue.fetch_position().await {
                    Ok(r) => {
                        me.note_position_fetch_ok(v, now);
                        Ok(Some(r))
                    }
                    Err(e) => {
                        me.note_position_fetch_failed(v, &e, now);
                        Ok(None)
                    }
                }
            })
            .await;
        let mut reads: [Option<f64>; 2] = [None, None];
        for (v, r) in vs.iter().zip(got) {
            reads[v.idx()] = r?;
        }
        let mirror = self.mirror_cfg.borrow().clone();
        let applied = match (mirror, reads) {
            (Some(mc), [Some(e), Some(h)]) => {
                let unsettled = mc.live_guard.as_ref().and_then(|g| self.live_unsettled([e, h], g, &mc.live_trades_csv).map(|w| (g, w)));
                if let Some((g, why)) = unsettled {
                    // the live bot is mid-execution: do not copy a half-settled position; the mirror task
                    // retries in `retry_sec` (this skip counts as guard retry 1)
                    self.note_mirror_skip(&why, MirrorReason::Reconcile, g);
                    self.kick_mirror(crate::clock::now() + g.retry_sec);
                    false
                } else {
                    // lots after positions: the live bot rewrites the lots file right after its fills
                    let lots = read_live_lots(&mc.live_lots_json);
                    let snap = MirrorSnapshot { reason: MirrorReason::Reconcile, positions: [e, h], lots, seq_at_start };
                    match self.mirror_apply(&snap) {
                        MirrorOutcome::Applied => {
                            self.end_mirror_skip_episode();
                            true
                        }
                        MirrorOutcome::Busy => {
                            log_debug!(names::SHADOW, "[MIRROR] reconcile: shadow busy, skipped (next trigger takes over)");
                            false
                        }
                        MirrorOutcome::Raced => {
                            log_debug!(names::SHADOW, "[MIRROR] reconcile: raced with an execution, skipped");
                            false
                        }
                    }
                }
            }
            (Some(_), _) => {
                log_debug!(names::SHADOW, "[MIRROR] reconcile: not every position was read, skipped");
                false
            }
            (None, _) => false,
        };
        if hedge && !applied {
            self.maybe_hedge().await?;
        }
        Ok(())
    }

    /// No execution in flight and both venue locks free (asyncio `_lock_free`: no holder, no waiter).
    pub fn mirror_idle(&self) -> bool {
        let exec_idle = self.exec_tasks.borrow().iter().all(|h| h.is_finished());
        exec_idle && self.lock_free(VenueId::Entropy) && self.lock_free(VenueId::Hedge)
    }

    /// Apply a snapshot in one synchronous span (see module docs). SHADOW only.
    pub fn mirror_apply(&self, snap: &MirrorSnapshot) -> MirrorOutcome {
        if !self.mirror_idle() {
            return MirrorOutcome::Busy;
        }
        let mut changed = false;
        let (old_pos, new_pos, old_lots, new_lots, lots_changed);
        {
            let mut st = self.st.borrow_mut();
            if st.exec_seq != snap.seq_at_start {
                return MirrorOutcome::Raced;
            }
            old_pos = [st.v[0].position, st.v[1].position];
            for id in VenueId::ALL {
                let i = id.idx();
                let r = snap.positions[i];
                let delta = r - st.v[i].position;
                // as a reconcile adoption (engine.py:1912-1931): cash -= delta * mid, position = chain
                if delta.abs() > 1e-12 {
                    let mid = self.v(id).book().borrow().mid();
                    if let Some(mid) = mid {
                        st.v[i].cash -= delta * mid;
                    }
                    st.v[i].position = r;
                    changed = true;
                }
            }
            new_pos = [st.v[0].position, st.v[1].position];
            if st.reconcile_pending.iter().any(|p| p.is_some()) {
                changed = true;
            }
            // local now equals chain: a pending Lighter confirmation is moot
            st.reconcile_pending = [None, None];
            old_lots = (st.lots.len(), lots_sum(&st.lots), st.lots_side);
            lots_changed = match &snap.lots {
                Some(lf) if lf.lots != st.lots || lf.side != st.lots_side => {
                    st.lots = lf.lots.clone();
                    st.lots_side = lf.side;
                    true
                }
                _ => false,
            };
            new_lots = (st.lots.len(), lots_sum(&st.lots), st.lots_side);
        }
        if lots_changed {
            changed = true;
            // still the same synchronous span (no await): the shadow's own lots file
            self.lots_save();
        }
        let (en, hn) = (self.entropy().name().to_string(), self.hedge().name().to_string());
        let args: Vec<crate::pyfmt::PyArg> = vec![
            snap.reason.as_str().into(),
            en.into(),
            old_pos[0].into(),
            new_pos[0].into(),
            hn.into(),
            old_pos[1].into(),
            new_pos[1].into(),
            old_lots.0.into(),
            old_lots.1.into(),
            old_lots.2.into(),
            new_lots.0.into(),
            new_lots.1.into(),
            new_lots.2.into(),
            if snap.lots.is_some() { "" } else { " (live lots unreadable)" }.into(),
        ];
        let fmt = "[MIRROR] %s: %s %+.6g -> %+.6g, %s %+.6g -> %+.6g, lots %d (%.6g, side %+d) -> %d (%.6g, side %+d)%s";
        // a mirror that changed nothing is DEBUG (every 30 s otherwise)
        let level = if changed { crate::logfmt::Level::Info } else { crate::logfmt::Level::Debug };
        crate::logfmt::emit(level, names::SHADOW, fmt, &args);
        MirrorOutcome::Applied
    }
}

/// One mirror run: wait until idle, read, apply; retry while busy or raced. With `cfg.live_guard`, a
/// snapshot taken while the LIVE bot is mid-execution is not applied: retried every `retry_sec`, applied
/// anyway after `max_retries` skips (DESIGN §12.24).
pub async fn run_mirror(eng: &Rc<Engine>, reason: MirrorReason, cfg: &MirrorConfig) {
    run_mirror_from(eng, reason, cfg, 0).await
}

/// [`run_mirror`] with `guard_tries` guard skips already spent (1 for a retry kicked by a reconcile pass).
async fn run_mirror_from(eng: &Rc<Engine>, reason: MirrorReason, cfg: &MirrorConfig, mut guard_tries: u32) {
    let mut attempts = 0u32;
    loop {
        if eng.stop.is_set() {
            return;
        }
        // do not spend REST reads while an execution is in flight
        while !eng.mirror_idle() {
            if attempts >= cfg.max_retries {
                log_debug!(names::SHADOW, "[MIRROR] %s: shadow busy, skipped (next trigger takes over)", reason.as_str());
                return;
            }
            attempts += 1;
            if eng.stop.wait_timeout(cfg.retry_sec).await {
                return;
            }
        }
        let snap = match take_snapshot(eng, reason, cfg).await {
            Ok(s) => s,
            Err(e) => {
                log_warning!(names::SHADOW, "[MIRROR] %s: position read failed: %s", reason.as_str(), e.py_repr());
                return;
            }
        };
        if let Some(g) = &cfg.live_guard {
            if let Some(why) = eng.live_unsettled(snap.positions, g, &cfg.live_trades_csv) {
                if guard_tries < g.max_retries {
                    eng.note_mirror_skip(&why, reason, g);
                    guard_tries += 1;
                    if eng.stop.wait_timeout(g.retry_sec).await {
                        return;
                    }
                    continue;
                }
                log_info!(
                    names::SHADOW,
                    "[MIRROR] %s: live bot still unsettled after %d retries (%s) — applied anyway",
                    reason.as_str(),
                    guard_tries,
                    why
                );
            }
        }
        match eng.mirror_apply(&snap) {
            MirrorOutcome::Applied => {
                eng.end_mirror_skip_episode();
                return;
            }
            MirrorOutcome::Busy | MirrorOutcome::Raced => {
                if attempts >= cfg.max_retries {
                    log_debug!(names::SHADOW, "[MIRROR] %s: raced with an execution, skipped", reason.as_str());
                    return;
                }
                attempts += 1;
                if eng.stop.wait_timeout(cfg.retry_sec).await {
                    return;
                }
            }
        }
    }
}

/// The mirror loop (periodic + trades-CSV watcher + busy retries).
pub async fn mirror_loop(eng: Rc<Engine>, cfg: MirrorConfig) {
    let mut watcher = TradesCsvWatcher::new(cfg.live_trades_csv.clone());
    watcher.poll();
    let mut next_periodic = crate::clock::now() + cfg.interval_sec;
    let mut trade_due: Option<f64> = None;
    log_info!(
        names::SHADOW,
        "[MIRROR] started: every %.0fs and %.0fs after a row in %s (lots from %s)",
        cfg.interval_sec,
        cfg.after_trade_delay_sec,
        cfg.live_trades_csv.display().to_string(),
        cfg.live_lots_json.display().to_string()
    );
    while !eng.stop.is_set() {
        if eng.stop.wait_timeout(cfg.watch_poll_sec).await {
            break;
        }
        let now = crate::clock::now();
        if watcher.poll() {
            // the newest append wins (several rows in a burst -> one mirror after the last)
            trade_due = Some(now + cfg.after_trade_delay_sec);
        }
        // a reconcile pass that skipped on the live guard asked for a retry (guard retry 1 already spent)
        let kicked = eng.take_mirror_kick(now);
        let reason = if trade_due.is_some_and(|d| now >= d) {
            trade_due = None;
            Some((MirrorReason::LiveTrade, 0))
        } else if now >= next_periodic {
            Some((MirrorReason::Periodic, 0))
        } else if kicked {
            Some((MirrorReason::Reconcile, 1))
        } else {
            None
        };
        if let Some((r, tries)) = reason {
            run_mirror_from(&eng, r, &cfg, tries).await;
            next_periodic = crate::clock::now() + cfg.interval_sec;
        }
    }
}

/// Spawn the mirror as task `mirror` (started by `Engine::start_tasks` in SHADOW mode).
pub fn start_mirror(eng: &Rc<Engine>, cfg: MirrorConfig) -> NamedTask {
    crate::sync::spawn_named("mirror", mirror_loop(Rc::clone(eng), cfg))
}

// =============================================================================================
// Live-log harness: midline mirror + live in-flight guard (DESIGN §12.24, NOTES/shadow-harness.md)
// =============================================================================================

/// A midline value read from the live console log.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LiveMidline {
    /// the live `cfg.midline_bps` after this line
    pub bps: f64,
    /// `[MIDLINE] dual:` line: the live `(midline_sell_bps, midline_buy_bps)` after it
    pub dual: Option<(f64, f64)>,
    /// from a `[MIDLINE]` refresh line (the live window is ready); false for the startup `pair ...` line
    pub refresh: bool,
}

/// One live console-log line that matters to the harness (logger `engine`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum LiveEvent {
    /// a line after which the live `cfg.midline_bps` has this value
    Midline(LiveMidline),
    /// `[ARB] ...` — `_execute` started (both venue locks held)
    ExecStart,
    /// `[SETTLED] ...` — both legs (and chases) settled; close-gap repair + trades row still to come
    ExecSettled,
    /// `execute failed` (log.exception) — `_execute` raised, no trades row
    ExecFailed,
    /// `[HEDGE] net ... — BUY|SELL ...` / `... split across both legs ...` — a hedge send started
    HedgeStart,
    /// `[HEDGE SETTLED] ...` or `[HEDGE] <venue>: <err>` — that hedge send finished
    HedgeDone,
    /// `[RISK] REDUCE pair by ...` — `_reduce_pair` sends (no completion line)
    ReduceStart,
    /// `LIVE — real orders will be sent ...` — the live bot (re)started: nothing is in flight
    Restart,
}

/// Leading `%+.2f`/`%+.1f`/`%.1f` number of `s`: `(value, rest)`. `nan`/`inf` are not numbers here.
fn lead_num(s: &str) -> Option<(f64, &str)> {
    let b = s.as_bytes();
    let mut i = 0;
    if i < b.len() && (b[i] == b'+' || b[i] == b'-') {
        i += 1;
    }
    let d0 = i;
    while i < b.len() && (b[i].is_ascii_digit() || b[i] == b'.') {
        i += 1;
    }
    if i == d0 {
        return None;
    }
    let v: f64 = s[..i].parse().ok()?;
    v.is_finite().then_some((v, &s[i..]))
}

/// `"<a> -> <b><tail>"`: `(a, b, rest after tail)`.
fn arrow(s: &str, tail: &str) -> Option<(f64, f64, ())> {
    let (a, r) = lead_num(s)?;
    let r = r.strip_prefix(" -> ")?;
    let (b, r) = lead_num(r)?;
    r.starts_with(tail).then_some((a, b, ()))
}

/// The live midline after a live `engine` message, for every Python line that changes `cfg.midline_bps`:
/// * `_refresh_midline` (engine.py:2138): `[MIDLINE] %+.2f -> %+.2f bps (median of %d min, window %gh) ...`
/// * dual track (engine.py:2127, `cfg.midline_bps = med` = the `mid`): `[MIDLINE] dual: sell edge %+.2f ->
///   %+.2f (hurdle %+.2f), buy edge %+.2f -> %+.2f (hurdle %+.2f); mid %+.2f (%d min, %gh)`
/// * `apply_midline` (engine.py:2008-2013, csv loop; not used by the default setup): `[MIDLINE] refreshed %+.1f -> %+.1f
///   bps (...)` and `[MIDLINE] drift %+.1f bps: midline %+.1f -> %+.1f (...)`
/// * startup (engine.py:279-283, before any refresh): `pair <LABEL>(...)-...: midline=%+.2fbps band=...`
///   where LABEL is the primary venue's label (ENTROPY for io, XYZ for xyz, etc.)
///
/// `[MIDLINE] seeded ...` and `[MIDLINE] not enough recorded minutes yet, keeping ...` change nothing.
pub fn parse_midline_msg(msg: &str) -> Option<LiveMidline> {
    // Parse startup banner: "pair <LABEL>(...): midline=..." where LABEL is any primary venue name
    if let Some(rest) = msg.strip_prefix("pair ") {
        let i = rest.find(": midline=")?;
        let (v, tail) = lead_num(&rest[i + ": midline=".len()..])?;
        return tail.starts_with("bps").then_some(LiveMidline { bps: v, dual: None, refresh: false });
    }
    let rest = msg.strip_prefix("[MIDLINE] ")?;
    let refresh = |bps: f64| Some(LiveMidline { bps, dual: None, refresh: true });
    if let Some(r) = rest.strip_prefix("refreshed ") {
        let (_, b, ()) = arrow(r, " bps (")?;
        return refresh(b);
    }
    if let Some(r) = rest.strip_prefix("drift ") {
        let (_, r) = lead_num(r)?;
        let r = r.strip_prefix(" bps: midline ")?;
        let (_, b, ()) = arrow(r, " (")?;
        return refresh(b);
    }
    if let Some(r) = rest.strip_prefix("dual: sell edge ") {
        let (_, sell) = {
            let (a, r2) = lead_num(r)?;
            let r2 = r2.strip_prefix(" -> ")?;
            let (b, _) = lead_num(r2)?;
            (a, b)
        };
        let j = r.find("buy edge ")?;
        let (_, buy, ()) = arrow(&r[j + "buy edge ".len()..], " (hurdle ")?;
        let k = r.find("; mid ")?;
        let (mid, tail) = lead_num(&r[k + "; mid ".len()..])?;
        return tail.starts_with(" (").then_some(LiveMidline { bps: mid, dual: Some((sell, buy)), refresh: true });
    }
    let (_, b, ()) = arrow(rest, " bps (median of ")?;
    refresh(b)
}

/// Classify one live `engine` message (see [`LiveEvent`]; engine.py `_execute`, `_hedge`, `_reduce_pair`,
/// `_execute_locked`, `_run_inner`).
pub fn parse_live_event(msg: &str) -> Option<LiveEvent> {
    if let Some(m) = parse_midline_msg(msg) {
        return Some(LiveEvent::Midline(m));
    }
    if msg.starts_with("[ARB] ") {
        return Some(LiveEvent::ExecStart);
    }
    if msg.starts_with("[SETTLED] ") {
        return Some(LiveEvent::ExecSettled);
    }
    if msg == "execute failed" {
        return Some(LiveEvent::ExecFailed);
    }
    if msg.starts_with("[HEDGE SETTLED] ") {
        return Some(LiveEvent::HedgeDone);
    }
    if let Some(r) = msg.strip_prefix("[HEDGE] ") {
        if r.starts_with("net ") {
            // a send: "net %+.6g — BUY|SELL %.6g on %s @%.6g" / "net %+.6g split across both legs — ...";
            // "another leg is in flight" / "below hedgeable minimum" send nothing
            if r.contains(" — BUY ") || r.contains(" — SELL ") {
                return Some(LiveEvent::HedgeStart);
            }
            return None;
        }
        // "[HEDGE] %s: %s" — the send returned an error / unresolved
        return Some(LiveEvent::HedgeDone);
    }
    if msg.starts_with("[RISK] REDUCE pair by ") {
        return Some(LiveEvent::ReduceStart);
    }
    if msg.starts_with("LIVE — real orders will be sent") {
        return Some(LiveEvent::Restart);
    }
    None
}

/// Wall time of a live log line from its `HH:MM:SS.mmm` prefix (box local time, as Python's `asctime`):
/// the latest such instant not more than 60 s after `now`.
pub fn line_epoch(hh: u32, mm: u32, ss: u32, ms: u32, now: f64) -> f64 {
    let (h, m, s, _) = crate::clock::local_hms_ms(now);
    let now_tod = (h * 3600 + m * 60 + s) as f64 + (now - now.floor());
    let tod = (hh * 3600 + mm * 60 + ss) as f64 + ms as f64 / 1000.0;
    let mut d = (now_tod - tod).rem_euclid(86_400.0);
    if d > 86_400.0 - 60.0 {
        d -= 86_400.0; // a line stamped a little ahead of our clock
    }
    now - d
}

/// What the live bot has in flight, from its console log (times = [`line_epoch`] of the opening line).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct LiveExecState {
    /// `[ARB]` seen, no `[SETTLED]` yet
    pub exec_open: Option<f64>,
    /// `[SETTLED]` seen: close-gap repair and the trades row may still be pending
    pub settling: Option<f64>,
    /// a hedge send without its `[HEDGE SETTLED]` / error line yet
    pub hedge_open: Option<f64>,
    /// `[RISK] REDUCE` sends (no completion line)
    pub reduce_open: Option<f64>,
}

impl LiveExecState {
    pub fn apply(&mut self, ev: &LiveEvent, ts: f64) {
        match ev {
            LiveEvent::ExecStart => {
                // a new `_execute` needs both locks: the previous one has written its row
                self.exec_open = Some(ts);
                self.settling = None;
            }
            LiveEvent::ExecSettled => {
                self.exec_open = None;
                self.settling = Some(ts);
            }
            LiveEvent::ExecFailed => {
                self.exec_open = None;
                self.settling = None;
            }
            LiveEvent::HedgeStart => self.hedge_open = Some(ts),
            LiveEvent::HedgeDone => self.hedge_open = None,
            LiveEvent::ReduceStart => self.reduce_open = Some(ts),
            LiveEvent::Restart => *self = LiveExecState::default(),
            LiveEvent::Midline(_) => {}
        }
    }

    /// Why the live bot is mid-execution at `now` (None: settled). `last_row_ts` = `ts` of the newest
    /// live trades row (the last thing `_execute` does). A phase older than `max_age` is stale (a missed
    /// line must not block the mirror forever); `[RISK] REDUCE` counts for `reduce_sec`.
    pub fn in_flight(&self, now: f64, last_row_ts: Option<f64>, max_age: f64, reduce_sec: f64) -> Option<String> {
        use crate::pyfmt::{percent_format, PyArg};
        let age = |t: f64| now - t;
        if let Some(t) = self.exec_open.filter(|t| age(*t) <= max_age) {
            return Some(percent_format("live execution in flight ([ARB] %.1fs ago, no [SETTLED] yet)", &[PyArg::F(age(t))]));
        }
        if let Some(t) = self.settling.filter(|t| age(*t) <= max_age) {
            // the row is written after the [SETTLED] line (ms-truncated line stamp vs %.3f row ts)
            if !last_row_ts.is_some_and(|r| r >= t - 0.001) {
                return Some(percent_format("live execution settling ([SETTLED] %.1fs ago, no trades row yet)", &[PyArg::F(age(t))]));
            }
        }
        if let Some(t) = self.hedge_open.filter(|t| age(*t) <= max_age) {
            return Some(percent_format("live hedge in flight ([HEDGE] %.1fs ago, no [HEDGE SETTLED] yet)", &[PyArg::F(age(t))]));
        }
        if let Some(t) = self.reduce_open.filter(|t| age(*t) <= reduce_sec) {
            return Some(percent_format("live [RISK] REDUCE %.1fs ago", &[PyArg::F(age(t))]));
        }
        None
    }
}

/// Result of [`LogTail::backfill`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Backfill {
    /// newest midline value in the whole file (scanned backwards from the end)
    pub last_midline: Option<LiveMidline>,
    /// the complete lines of the last `recent_bytes` (in-flight state at start)
    pub recent: Vec<String>,
}

const TAIL_CHUNK: u64 = 64 * 1024;
/// a "line" longer than this without a newline is dropped (garbage, never a log record)
const TAIL_MAX_PARTIAL: usize = 1 << 20;

/// Read-only tail of an append-only log: byte offset of the next unread line, the file identity (a new
/// inode = rotated: read the new file from the start), truncation (size below the offset: from the start),
/// and the partial last line (kept until its newline arrives).
#[derive(Debug, Clone)]
pub struct LogTail {
    pub path: PathBuf,
    /// offset of the first byte not yet returned (always just after a newline, or 0)
    pub offset: u64,
    id: Option<(u64, u64)>,
    partial: Vec<u8>,
    /// at most this many bytes are read per poll (the rest on the next poll)
    pub max_read: u64,
}

fn file_id(m: &std::fs::Metadata) -> Option<(u64, u64)> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Some((m.dev(), m.ino()))
    }
    #[cfg(not(unix))]
    {
        let _ = m;
        None
    }
}

fn read_range(f: &mut std::fs::File, start: u64, end: u64) -> std::io::Result<Vec<u8>> {
    use std::io::{Read, Seek, SeekFrom};
    f.seek(SeekFrom::Start(start))?;
    let mut buf = Vec::with_capacity((end - start) as usize);
    f.take(end - start).read_to_end(&mut buf)?;
    Ok(buf)
}

fn split_lines(b: &[u8]) -> Vec<String> {
    String::from_utf8_lossy(b).split('\n').map(|l| l.trim_end_matches('\r')).filter(|l| !l.is_empty()).map(str::to_string).collect()
}

impl LogTail {
    pub fn new(path: PathBuf) -> Self {
        LogTail { path, offset: 0, id: None, partial: Vec::new(), max_read: 8 << 20 }
    }

    /// Start at the end of the last COMPLETE line (a partial last line is returned by the next poll once
    /// complete). Scans backwards (64 KiB chunks) for the newest midline line and returns the complete lines
    /// of the last `recent_bytes`. A missing/unreadable file starts at offset 0.
    pub fn backfill(&mut self, recent_bytes: u64) -> Backfill {
        let mut out = Backfill::default();
        self.offset = 0;
        self.partial.clear();
        self.id = None;
        let Ok(mut f) = std::fs::File::open(&self.path) else {
            return out;
        };
        let Ok(meta) = f.metadata() else {
            return out;
        };
        self.id = file_id(&meta);
        let len = meta.len();
        // end of the last complete line
        let mut end = 0u64;
        let mut pos = len;
        while pos > 0 {
            let start = pos.saturating_sub(TAIL_CHUNK);
            let Ok(buf) = read_range(&mut f, start, pos) else {
                return out;
            };
            if let Some(i) = buf.iter().rposition(|c| *c == b'\n') {
                end = start + i as u64 + 1;
                break;
            }
            pos = start;
        }
        self.offset = end;
        // newest midline, backwards
        let mut pos = end;
        let mut carry: Vec<u8> = Vec::new(); // head of the line that continues past `pos`
        'scan: while pos > 0 {
            let start = pos.saturating_sub(TAIL_CHUNK);
            let Ok(mut buf) = read_range(&mut f, start, pos) else {
                break;
            };
            buf.extend_from_slice(&carry);
            let first_nl = if start == 0 { None } else { buf.iter().position(|c| *c == b'\n') };
            let (head, body) = match first_nl {
                Some(i) => (buf[..i].to_vec(), &buf[i + 1..]),
                None if start == 0 => (Vec::new(), &buf[..]),
                None => {
                    carry = buf;
                    pos = start;
                    continue;
                }
            };
            for line in split_lines(body).iter().rev() {
                if let Some(m) = crate::logfmt::parse_line(line).filter(|p| p.logger == names::ENGINE).and_then(|p| parse_midline_msg(&p.msg)) {
                    out.last_midline = Some(m);
                    break 'scan;
                }
            }
            carry = head;
            pos = start;
        }
        // recent complete lines
        let start = end.saturating_sub(recent_bytes);
        if let Ok(buf) = read_range(&mut f, start, end) {
            let body = if start == 0 {
                &buf[..]
            } else {
                match buf.iter().position(|c| *c == b'\n') {
                    Some(i) => &buf[i + 1..],
                    None => &buf[buf.len()..],
                }
            };
            out.recent = split_lines(body);
        }
        out
    }

    /// New complete lines since the last call. Rotation (another file at the path) and truncation (size
    /// below the offset) restart at offset 0; a missing file returns nothing (the offset is kept).
    pub fn poll(&mut self) -> Vec<String> {
        // open first, then fstat: the size and identity belong to the file actually read
        let Ok(mut f) = std::fs::File::open(&self.path) else {
            return Vec::new();
        };
        let Ok(meta) = f.metadata() else {
            return Vec::new();
        };
        let id = file_id(&meta);
        let len = meta.len();
        if (self.id.is_some() && id != self.id) || len < self.offset {
            log_info!(
                names::SHADOW,
                "[MIRROR] live log %s %s — reading it from the start",
                self.path.display().to_string(),
                if len < self.offset { "truncated" } else { "rotated" }
            );
            self.offset = 0;
            self.partial.clear();
        }
        self.id = id;
        if len == self.offset {
            return Vec::new();
        }
        let end = len.min(self.offset + self.max_read);
        let Ok(buf) = read_range(&mut f, self.offset, end) else {
            return Vec::new();
        };
        self.offset += buf.len() as u64;
        self.partial.extend_from_slice(&buf);
        let Some(cut) = self.partial.iter().rposition(|c| *c == b'\n') else {
            if self.partial.len() > TAIL_MAX_PARTIAL {
                self.partial.clear();
            }
            return Vec::new();
        };
        let complete: Vec<u8> = self.partial.drain(..=cut).collect();
        split_lines(&complete)
    }
}

/// Live-log harness settings.
#[derive(Debug, Clone, PartialEq)]
pub struct HarnessConfig {
    /// `<live>/logs/console-<SYM>.log` (read-only)
    pub live_console_log: PathBuf,
    /// follow the live midline (default ON; `--no-mirror-midline` = false)
    pub mirror_midline: bool,
    /// tail poll period
    pub poll_sec: f64,
    /// an in-flight phase older than this is stale (a missed completion line)
    pub inflight_max_age_sec: f64,
    /// `[RISK] REDUCE` counts as in flight this long (it has no completion line)
    pub reduce_inflight_sec: f64,
    /// the startup backfill replays the in-flight state from the last this-many bytes
    pub backfill_recent_bytes: u64,
}

impl HarnessConfig {
    pub fn new(live_console_log: PathBuf, mirror_midline: bool) -> Self {
        HarnessConfig { live_console_log, mirror_midline, poll_sec: 0.5, inflight_max_age_sec: 30.0, reduce_inflight_sec: 10.0, backfill_recent_bytes: 256 * 1024 }
    }
}

/// SHADOW live-log harness state (`Engine.harness`).
#[derive(Debug, Clone)]
pub struct Harness {
    pub cfg: HarnessConfig,
    pub tail: LogTail,
    pub exec: LiveExecState,
    /// newest live midline (None until a midline line was seen)
    pub live_midline: Option<LiveMidline>,
    /// a live value has been applied: from now on the own refresh only logs `[MIDLINE-OWN]`
    pub following: bool,
    /// the shadow's own `cfg.midline_bps` / `midline_sell_bps` / `midline_buy_bps` (what Python would have)
    pub own_bps: f64,
    pub own_sell_bps: f64,
    pub own_buy_bps: f64,
    /// a `[MIRROR] skipped:` line was logged and no mirror applied since
    pub skip_episode: bool,
    /// a reconcile pass skipped on the guard: the mirror task retries at this time
    pub kick_due: Option<f64>,
}

impl Harness {
    pub fn new(cfg: HarnessConfig, engine_cfg: &Config) -> Self {
        let tail = LogTail::new(cfg.live_console_log.clone());
        Harness {
            cfg,
            tail,
            exec: LiveExecState::default(),
            live_midline: None,
            following: false,
            own_bps: engine_cfg.midline_bps,
            own_sell_bps: engine_cfg.midline_sell_bps,
            own_buy_bps: engine_cfg.midline_buy_bps,
            skip_episode: false,
            kick_due: None,
        }
    }

    /// Feed one live line; true when it carried a midline value.
    pub fn ingest(&mut self, line: &str, now: f64) -> bool {
        let Some(p) = crate::logfmt::parse_line(line) else {
            return false;
        };
        if p.logger != names::ENGINE {
            return false;
        }
        match parse_live_event(&p.msg) {
            Some(LiveEvent::Midline(m)) => {
                self.live_midline = Some(m);
                true
            }
            Some(ev) => {
                self.exec.apply(&ev, line_epoch(p.hh, p.mm, p.ss, p.ms, now));
                false
            }
            None => false,
        }
    }
}

/// `ts` of the newest row of the live trades CSV (first column, `%.3f` epoch); None when there is no
/// data row. Reads only the last 4 KiB.
pub fn last_trades_row_ts(path: &std::path::Path) -> Option<f64> {
    let mut f = std::fs::File::open(path).ok()?;
    let len = f.metadata().ok()?.len();
    let buf = read_range(&mut f, len.saturating_sub(4096), len).ok()?;
    let text = String::from_utf8_lossy(&buf);
    let last = text.trim_end_matches(['\n', '\r']).rsplit('\n').next()?;
    let ts: f64 = last.split(',').next()?.trim().parse().ok()?;
    ts.is_finite().then_some(ts)
}

impl Engine {
    /// Startup backfill (called by `start_tasks` before any task has run): the newest live midline (applied
    /// at once when mirroring) and the in-flight state of the last bytes of the live log.
    pub fn harness_backfill(&self) {
        let (path, mirror_midline, last) = {
            let mut hb = self.harness.borrow_mut();
            let Some(h) = hb.as_mut() else {
                return;
            };
            let bf = h.tail.backfill(h.cfg.backfill_recent_bytes);
            let now = crate::clock::now();
            for l in &bf.recent {
                h.ingest(l, now);
            }
            h.live_midline = bf.last_midline;
            (h.cfg.live_console_log.display().to_string(), h.cfg.mirror_midline, bf.last_midline)
        };
        match (mirror_midline, last) {
            (true, Some(m)) => log_info!(names::SHADOW, "[MIRROR] following the live midline from %s (newest value %+.2f)", path, m.bps),
            (true, None) => log_info!(
                names::SHADOW,
                "[MIRROR] following the live midline from %s (no midline line yet: own midline until one appears)",
                path
            ),
            (false, _) => log_info!(names::SHADOW, "[MIRROR] tailing %s for the mirror guard (midline not mirrored)", path),
        }
        self.harness_apply_midline();
    }

    /// Read the new live-log lines (in-flight state, midline) and apply the live midline when mirroring.
    pub fn harness_poll(&self) {
        let midline_seen = {
            let mut hb = self.harness.borrow_mut();
            let Some(h) = hb.as_mut() else {
                return;
            };
            let lines = h.tail.poll();
            let now = crate::clock::now();
            let mut seen = false;
            for l in &lines {
                seen |= h.ingest(l, now);
            }
            seen
        };
        if midline_seen {
            self.harness_apply_midline();
        }
    }

    /// Apply the newest live midline exactly as Python applies a refresh (`_refresh_midline`,
    /// engine.py:2137-2144; the dual branch also copies the sell/buy edges): `cfg.midline_bps = new`,
    /// `_armed` reset, `_midline_ready = True` (refresh lines only), then `_update_evt.set()` like
    /// `_midline_loop`. No venue-lock condition: that belongs to `apply_midline` (csv loop), which the default setup never
    /// runs (`midline_window_h > 0`) and Python's in-memory refresh does not check.
    pub fn harness_apply_midline(&self) {
        let live = {
            let mut hb = self.harness.borrow_mut();
            let Some(h) = hb.as_mut() else {
                return;
            };
            if !h.cfg.mirror_midline {
                return;
            }
            let Some(m) = h.live_midline else {
                return;
            };
            if !h.following {
                // from now on the own refresh only logs; its value so far is the current config value
                let cfg = self.cfg.borrow();
                h.own_bps = cfg.midline_bps;
                h.own_sell_bps = cfg.midline_sell_bps;
                h.own_buy_bps = cfg.midline_buy_bps;
                h.following = true;
            }
            m
        };
        let old = {
            let mut cfg = self.cfg.borrow_mut();
            let dual_differs = live.dual.is_some_and(|(s, b)| s != cfg.midline_sell_bps || b != cfg.midline_buy_bps);
            if live.bps == cfg.midline_bps && !dual_differs {
                return;
            }
            let old = cfg.midline_bps;
            cfg.midline_bps = live.bps;
            if let Some((s, b)) = live.dual {
                cfg.midline_sell_bps = s;
                cfg.midline_buy_bps = b;
            }
            old
        };
        {
            let mut st = self.st.borrow_mut();
            st.armed = [None, None]; // re-arm on new band
            if live.refresh {
                st.midline_ready = true;
            }
        }
        log_info!(names::SHADOW, "[MIRROR] midline %+.2f -> %+.2f (live)", old, live.bps);
        self.update_evt.set();
    }

    /// The shadow's own refresh while the live midline is followed (hook in `refresh_midline`, after the
    /// median): Python's change test against the OWN value, `[MIDLINE-OWN]` + Python's text where Python
    /// would log `[MIDLINE]`, `_midline_ready = True`; `cfg` and `_armed` untouched. False (Python path)
    /// when not following.
    pub fn own_midline_refresh(&self, cfg: &Config, st: &mut EngineState, med: f64, n: usize) -> bool {
        let mut hb = self.harness.borrow_mut();
        let Some(h) = hb.as_mut() else {
            return false;
        };
        if !(h.cfg.mirror_midline && h.following) {
            return false;
        }
        if cfg.dual_track && st.sell_hist.len() >= 60 && st.buy_hist.len() >= 60 {
            let (ms, mb) = (crate::engine::midline::median(&st.sell_hist), crate::engine::midline::median(&st.buy_hist));
            if (ms - h.own_sell_bps).abs() >= 0.1 || (mb - h.own_buy_bps).abs() >= 0.1 {
                log_info!(
                    names::SHADOW,
                    "[MIDLINE-OWN] dual: sell edge %+.2f -> %+.2f (hurdle %+.2f), buy edge %+.2f -> %+.2f (hurdle %+.2f); mid %+.2f (%d min, %gh)",
                    h.own_sell_bps,
                    ms,
                    ms + cfg.upper_bps,
                    h.own_buy_bps,
                    mb,
                    mb + cfg.lower_bps,
                    med,
                    n,
                    cfg.midline_window_h
                );
                h.own_sell_bps = ms;
                h.own_buy_bps = mb;
            }
            h.own_bps = med;
            st.midline_ready = true;
            return true;
        }
        if (med - h.own_bps).abs() >= 0.1 {
            log_info!(
                names::SHADOW,
                "[MIDLINE-OWN] %+.2f -> %+.2f bps (median of %d min, window %gh) band now [%+.2f, %+.2f]; live %+.2f applied",
                h.own_bps,
                med,
                n,
                cfg.midline_window_h,
                med - cfg.lower_bps,
                med + cfg.upper_bps,
                cfg.midline_bps
            );
            h.own_bps = med;
        }
        st.midline_ready = true;
        true
    }

    /// Mirror guard (DESIGN §12.24): why a snapshot with the freshly read LIVE `positions` must not be
    /// applied now — the live log shows an execution/hedge in flight, the newest live trades row is younger
    /// than `fresh_row_sec`, or the live net `|ENTROPY + LIGHTER|` exceeds `_net_tol()` (the tolerance the
    /// live hedger uses, same config and books). None: apply.
    pub fn live_unsettled(&self, positions: [f64; 2], g: &LiveGuard, live_trades_csv: &std::path::Path) -> Option<String> {
        use crate::pyfmt::{percent_format, PyArg};
        self.harness_poll();
        let now = crate::clock::now();
        let row_ts = last_trades_row_ts(live_trades_csv);
        if let Some(h) = self.harness.borrow().as_ref() {
            if let Some(why) = h.exec.in_flight(now, row_ts, h.cfg.inflight_max_age_sec, h.cfg.reduce_inflight_sec) {
                return Some(why);
            }
        }
        if let Some(ts) = row_ts {
            let age = now - ts;
            if age < g.fresh_row_sec && age > -60.0 {
                return Some(percent_format("live trades row %.1fs old", &[PyArg::F(age)]));
            }
        }
        let net = 0.0 + positions[0] + positions[1];
        let tol = self.net_tol();
        if net.abs() > tol {
            return Some(percent_format("live net %+.6g over the hedge tolerance %.6g", &[PyArg::F(net), PyArg::F(tol)]));
        }
        None
    }

    /// INFO `[MIRROR] skipped: <reason> (...)` once per skip episode (until a mirror applies).
    pub fn note_mirror_skip(&self, why: &str, reason: MirrorReason, g: &LiveGuard) {
        let first = match self.harness.borrow_mut().as_mut() {
            Some(h) => !std::mem::replace(&mut h.skip_episode, true),
            None => true,
        };
        if first {
            log_info!(
                names::SHADOW,
                "[MIRROR] skipped: %s (%s mirror; retry every %gs, applied anyway after %d retries)",
                why,
                reason.as_str(),
                g.retry_sec,
                g.max_retries
            );
        }
    }

    /// A mirror applied: the next skip starts a new episode.
    pub fn end_mirror_skip_episode(&self) {
        if let Some(h) = self.harness.borrow_mut().as_mut() {
            h.skip_episode = false;
        }
    }

    /// Ask the mirror task for a (guarded) retry at `due` (a reconcile pass skipped on the guard).
    pub fn kick_mirror(&self, due: f64) {
        if let Some(h) = self.harness.borrow_mut().as_mut() {
            if h.kick_due.is_none_or(|d| due < d) {
                h.kick_due = Some(due);
            }
        }
    }

    /// True (and cleared) when a kicked retry is due at `now`.
    pub fn take_mirror_kick(&self, now: f64) -> bool {
        match self.harness.borrow_mut().as_mut() {
            Some(h) if h.kick_due.is_some_and(|d| now >= d) => {
                h.kick_due = None;
                true
            }
            _ => false,
        }
    }
}

/// The `live-log` task: poll the live console log every `poll_sec` (midline mirror; the guard also polls
/// right before it decides).
pub async fn harness_loop(eng: Rc<Engine>) {
    let poll = eng.harness.borrow().as_ref().map_or(0.5, |h| h.cfg.poll_sec);
    while !eng.stop.is_set() {
        if eng.stop.wait_timeout(poll).await {
            break;
        }
        eng.harness_poll();
    }
}

/// SHADOW: backfill now (synchronously, before the strategy's first evaluation) and spawn `live-log`.
/// None when the engine has no harness.
pub fn start_harness(eng: &Rc<Engine>) -> Option<NamedTask> {
    if eng.harness.borrow().is_none() {
        return None;
    }
    eng.harness_backfill();
    Some(crate::sync::spawn_named("live-log", harness_loop(Rc::clone(eng))))
}
