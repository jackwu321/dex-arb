//! Lead-lag estimator: ring buffers, structural basis, grid CCF/LLR, impulse follow-through tracker.
//!
//! Everything here is synchronous and allocation-bounded: [`LeadLagEstimator::on_book`] is called from the
//! feeds' notify callback (no `await`, no `RefCell` borrow held by the caller).

use std::collections::VecDeque;

use crate::config::LeadLagConf;
use crate::venue::VenueId;

use super::state::EventRow;
use super::{BookSample, LeaderMode, PriceSource};

/// Hard cap on stored samples per venue (memory guard; window pruning is the usual bound).
pub const MAX_SAMPLES: usize = 20_000;
/// Rolling sample window size for per-venue feed-age (`recv - ex`) p50/p90 tracking.
const FEED_AGE_WINDOW: usize = 512;
/// Smoothing term of the lead-lag ratio.
const LLR_EPS: f64 = 0.05;
/// Auto mode needs this much LLR dominance to switch an established leader.
const SWITCH_MARGIN: f64 = 0.25;

/// One side's rolling estimates. Copyable so callers can take it out of the `RefCell`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct EstimatorSnapshot {
    pub leader: Option<VenueId>,
    pub llr_eh: f64,
    pub llr_he: f64,
    pub rho_peak_eh: f64,
    pub rho_peak_he: f64,
    pub lag_eh_sec: f64,
    pub lag_he_sec: f64,
    pub grid_samples: usize,
    pub basis_samples: usize,
    pub basis_bps: f64,
    pub beta: f64,
    pub hit_rate: f64,
    pub tau_lag_sec: f64,
    pub impulse_samples: usize,
    pub vol_entropy_bps: f64,
    pub vol_hedge_bps: f64,
    pub spread_entropy_bps: f64,
    pub spread_hedge_bps: f64,
    /// Rolling per-venue feed age (`recv_ts - ex_ts`) in milliseconds (0 when no exchange stamps yet).
    pub feed_age_entropy_p50_ms: f64,
    pub feed_age_entropy_p90_ms: f64,
    pub feed_age_hedge_p50_ms: f64,
    pub feed_age_hedge_p90_ms: f64,
    pub feed_age_entropy_samples: usize,
    pub feed_age_hedge_samples: usize,
}

impl Default for EstimatorSnapshot {
    fn default() -> Self {
        EstimatorSnapshot {
            leader: None,
            llr_eh: 0.0,
            llr_he: 0.0,
            rho_peak_eh: 0.0,
            rho_peak_he: 0.0,
            lag_eh_sec: 0.0,
            lag_he_sec: 0.0,
            grid_samples: 0,
            basis_samples: 0,
            basis_bps: 0.0,
            beta: 0.0,
            hit_rate: 0.0,
            tau_lag_sec: 0.0,
            impulse_samples: 0,
            vol_entropy_bps: 0.0,
            vol_hedge_bps: 0.0,
            spread_entropy_bps: 0.0,
            spread_hedge_bps: 0.0,
            feed_age_entropy_p50_ms: 0.0,
            feed_age_entropy_p90_ms: 0.0,
            feed_age_hedge_p50_ms: 0.0,
            feed_age_hedge_p90_ms: 0.0,
            feed_age_entropy_samples: 0,
            feed_age_hedge_samples: 0,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Probe {
    t0: f64,
    /// which venue is being treated as the leader for this probe
    leader: VenueId,
    dir: i32,
    impulse_bps: f64,
    zscore: f64,
    disloc_bps: f64,
    follower: VenueId,
    follower_spread_bps: f64,
    /// follower price at exchange time `t0` (used to measure true catch-up lag `tau`)
    follow0: f64,
    /// exchange-time execution latency (`leader feed_age_p50 + signal_persist_sec + order_latency(follower)`) at probe start (seconds)
    exec_latency_sec: f64,
    /// follower price at exchange time `t0 + exec_latency_sec` (realistic fill reference for beta/hit)
    follow_entry: f64,
    cost_bps: f64,
    tau: Option<f64>,
}

#[derive(Debug, Clone, Copy)]
struct Event {
    /// the direction (leader) this settled event belongs to; Auto mode keeps the two sets separate
    leader: VenueId,
    beta: f64,
    hit: bool,
    tau: f64,
}

/// Online lead-lag estimator for the Entropy/Hedge pair.
#[derive(Debug, Clone, Default)]
pub struct LeadLagEstimator {
    pub entropy: VecDeque<BookSample>,
    pub hedge: VecDeque<BookSample>,
    /// 1 Hz `(ts, Entropy/Hedge premium bps)` samples.
    basis_hist: VecDeque<(f64, f64)>,
    last_basis_ts: f64,
    last_refresh: f64,
    pub stats: EstimatorSnapshot,
    probes: VecDeque<Probe>,
    events: VecDeque<Event>,
    last_probe_ts: f64,
    /// taker fee bps `[entropy, hedge]`, injected by the engine (0.0 in unit tests)
    fee_bps: [f64; 2],
    /// Rolling measured feed ages `(recv_ts - ex_ts) * 1000.0` (ms) per venue `[entropy, hedge]`.
    feed_age_ms: [VecDeque<f64>; 2],
}

impl LeadLagEstimator {
    pub fn new() -> Self {
        Self::default()
    }

    /// Inject the follower taker fees used by the empirical hit-rate cost model.
    pub fn set_fee_bps(&mut self, entropy: f64, hedge: f64) {
        self.fee_bps = [entropy, hedge];
    }

    fn fee_bps(&self, v: VenueId) -> f64 {
        self.fee_bps[v.idx()]
    }

    fn samples(&self, v: VenueId) -> &VecDeque<BookSample> {
        match v {
            VenueId::Entropy => &self.entropy,
            VenueId::Hedge => &self.hedge,
        }
    }

    fn samples_mut(&mut self, v: VenueId) -> &mut VecDeque<BookSample> {
        match v {
            VenueId::Entropy => &mut self.entropy,
            VenueId::Hedge => &mut self.hedge,
        }
    }

    /// Latest sample of a venue (no staleness check).
    pub fn latest(&self, v: VenueId) -> Option<BookSample> {
        self.samples(v).back().copied()
    }

    /// Newest sample at or before `ts`; `None` before the venue's history starts. The old fallback to the
    /// oldest sample back-filled pre-history grid points with a constant price, which fast-forwarded the
    /// warm-up gate and injected fake zero returns into the CCF/volatility estimates.
    pub fn price_at(&self, v: VenueId, ts: f64, source: PriceSource) -> Option<f64> {
        let q = self.samples(v);
        for s in q.iter().rev() {
            if s.ts <= ts + 1e-9 {
                return Some(s.px(source));
            }
        }
        None
    }

    /// Newest sample in `[from, to]` — used for the leader extreme/retrace filter.
    pub fn extreme_in(
        &self,
        v: VenueId,
        from: f64,
        to: f64,
        source: PriceSource,
        want_max: bool,
    ) -> Option<f64> {
        let mut out: Option<f64> = None;
        for s in self.samples(v).iter().rev() {
            if s.ts < from {
                break;
            }
            if s.ts > to + 1e-9 {
                continue;
            }
            let p = s.px(source);
            out = Some(match out {
                None => p,
                Some(o) => {
                    if want_max {
                        o.max(p)
                    } else {
                        o.min(p)
                    }
                }
            });
        }
        out
    }

    /// Record a book update and run all incremental updates (basis, stats, impulse tracker).
    ///
    /// Samples are aligned on exchange time (`sample.ts = sample.ex_ts.unwrap_or(sample.recv_ts)`).
    /// When `sample.ex_ts` is present, `(recv_ts - ex_ts) * 1000` is recorded into the rolling
    /// per-venue feed-age window. Returns any impulse probes that settled on this update.
    pub fn on_book(&mut self, venue: VenueId, sample: BookSample, cfg: &LeadLagConf) -> Vec<EventRow> {
        let source = PriceSource::parse(&cfg.price_source);
        if let Some(age_sec) = sample.feed_age_sec() {
            let ages = &mut self.feed_age_ms[venue.idx()];
            ages.push_back(age_sec * 1000.0);
            while ages.len() > FEED_AGE_WINDOW {
                ages.pop_front();
            }
            self.refresh_feed_age_stats();
        }
        {
            let q = self.samples_mut(venue);
            // Keep each venue's alignment timeline non-decreasing (protects grid/price_at invariants).
            if q.back().is_some_and(|last| sample.ts < last.ts) {
                return Vec::new();
            }
            q.push_back(sample);
            let horizon = cfg.stats_window_sec.max(cfg.basis_window_sec) + 10.0;
            while q.front().is_some_and(|s| sample.ts - s.ts > horizon) || q.len() > MAX_SAMPLES {
                q.pop_front();
            }
        }
        self.push_basis(cfg);
        if sample.recv_ts - self.last_refresh >= cfg.stats_refresh_sec {
            self.refresh(cfg, sample.recv_ts);
        }
        let settled = self.update_probes(cfg, source);
        if !settled.is_empty() {
            // Do not wait for the next periodic refresh: a settled event can flip the empirical gates.
            self.refresh_empirical(cfg);
        }
        self.register_probe(cfg, source);
        settled
    }

    /// Rolling feed age p50 (ms) for `venue`, if at least one exchange-stamped frame has arrived.
    pub fn feed_age_p50_ms(&self, venue: VenueId) -> Option<f64> {
        let ages = &self.feed_age_ms[venue.idx()];
        if ages.is_empty() {
            None
        } else {
            Some(percentile_ms(ages, 0.50))
        }
    }

    /// Rolling feed age p90 (ms) for `venue`, if at least one exchange-stamped frame has arrived.
    pub fn feed_age_p90_ms(&self, venue: VenueId) -> Option<f64> {
        let ages = &self.feed_age_ms[venue.idx()];
        if ages.is_empty() {
            None
        } else {
            Some(percentile_ms(ages, 0.90))
        }
    }

    /// Effective feed age (ms) for `venue`: configured prior until `min_feed_age_samples` arrive,
    /// then measured rolling p50.
    fn effective_feed_age_ms(&self, venue: VenueId, cfg: &LeadLagConf) -> f64 {
        let min_samples = cfg.min_feed_age_samples.max(1) as usize;
        if self.feed_age_ms[venue.idx()].len() >= min_samples {
            self.feed_age_p50_ms(venue)
                .unwrap_or_else(|| cfg.feed_age_prior_ms(venue))
        } else {
            cfg.feed_age_prior_ms(venue)
        }
    }

    /// Exchange-time execution latency (seconds) when `leader` triggers an order on `follower`:
    /// `leader feed-age p50 (or prior until min_feed_age_samples) + signal_persist_sec + order_latency(follower)`.
    ///
    /// Because estimator timelines are exchange-time aligned, the follower's feed age only delays our
    /// local view of the follower (already reflected in reading `follow0`/`follow_entry` on the
    /// follower's exchange timeline). Our IOC arrives at the follower matching engine at roughly
    /// `t0_leader + leader_feed_age + signal_persist_sec + order_latency(follower)`.
    pub fn exec_latency_sec(&self, leader: VenueId, cfg: &LeadLagConf) -> f64 {
        let follower = leader.other();
        let leader_age_ms = self.effective_feed_age_ms(leader, cfg);
        (leader_age_ms / 1000.0)
            + cfg.signal_persist_sec.max(0.0)
            + cfg.order_latency_sec(follower)
    }

    /// Local-view latency diagnostic (seconds) for `follower`:
    /// `follower feed-age p50 (or prior until min_feed_age_samples) + order_latency(follower)`.
    /// Kept for status/logging diagnostics only; not used in exchange-time probe/entry math.
    pub fn view_latency_sec(&self, follower: VenueId, cfg: &LeadLagConf) -> f64 {
        let follower_age_ms = self.effective_feed_age_ms(follower, cfg);
        (follower_age_ms / 1000.0) + cfg.order_latency_sec(follower)
    }

    /// Estimated exchange-time catch-up lag (seconds) for `leader -> follower`.
    /// Prefers empirical median `tau_lag_sec` once warm, else falls back to CCF peak lag.
    pub fn catchup_lag_sec(&self, leader: VenueId, cfg: &LeadLagConf) -> f64 {
        if self.stats.impulse_samples >= cfg.min_impulse_samples.max(1) as usize
            && self.stats.tau_lag_sec > 0.0
        {
            return self.stats.tau_lag_sec;
        }
        let ccf_lag = match leader {
            VenueId::Entropy => self.stats.lag_eh_sec,
            VenueId::Hedge => self.stats.lag_he_sec,
        };
        if ccf_lag > 0.0 {
            ccf_lag
        } else {
            self.stats.tau_lag_sec.max(0.0)
        }
    }

    /// Expected remaining capture ratio after `exec_latency_sec`.
    /// Empirical settled probes already measure capture from `t0 + exec_latency`, while the cold-start
    /// `prior_beta` portion is discounted by the remaining fraction `(tau - exec_latency) / tau`.
    pub fn effective_beta(&self, leader: VenueId, cfg: &LeadLagConf) -> f64 {
        let exec_lat = self.exec_latency_sec(leader, cfg);
        let tau = self.catchup_lag_sec(leader, cfg);
        let base_beta = self.stats.beta.clamp(0.0, cfg.beta_cap);
        if exec_lat <= 0.0 || tau <= 0.0 {
            return base_beta;
        }
        let rem_frac = ((tau - exec_lat) / tau).clamp(0.0, 1.0);
        let w = (self.stats.impulse_samples as f64 / cfg.min_impulse_samples.max(1) as f64).min(1.0);
        (w * base_beta + (1.0 - w) * base_beta * rem_frac).clamp(0.0, cfg.beta_cap)
    }

    fn refresh_feed_age_stats(&mut self) {
        let e = &self.feed_age_ms[VenueId::Entropy.idx()];
        self.stats.feed_age_entropy_samples = e.len();
        if !e.is_empty() {
            self.stats.feed_age_entropy_p50_ms = percentile_ms(e, 0.50);
            self.stats.feed_age_entropy_p90_ms = percentile_ms(e, 0.90);
        }
        let h = &self.feed_age_ms[VenueId::Hedge.idx()];
        self.stats.feed_age_hedge_samples = h.len();
        if !h.is_empty() {
            self.stats.feed_age_hedge_p50_ms = percentile_ms(h, 0.50);
            self.stats.feed_age_hedge_p90_ms = percentile_ms(h, 0.90);
        }
    }

    /// Recompute the stats only when the refresh cadence has elapsed (the entry path used to call
    /// `refresh` on every book frame, which is O(grid x samples) and starves the single-thread runtime).
    pub fn maybe_refresh(&mut self, cfg: &LeadLagConf, now: f64) {
        if self.last_refresh <= 0.0 || now - self.last_refresh >= cfg.stats_refresh_sec {
            self.refresh(cfg, now);
        }
    }

    /// Recompute the structural basis. 1 Hz sampling of `(E/H - 1) * 1e4` at the common exchange
    /// timestamp `min(latest_E.ts, latest_H.ts)` so feed-age asymmetry does not bias the basis.
    fn push_basis(&mut self, cfg: &LeadLagConf) {
        let (Some(e), Some(h)) = (self.latest(VenueId::Entropy), self.latest(VenueId::Hedge))
        else {
            return;
        };
        let t_common = e.ts.min(h.ts);
        if t_common - self.last_basis_ts < 1.0 {
            return;
        }
        let (Some(em), Some(hm)) = (
            self.price_at(VenueId::Entropy, t_common, PriceSource::Mid),
            self.price_at(VenueId::Hedge, t_common, PriceSource::Mid),
        ) else {
            return;
        };
        if !(em > 0.0 && hm > 0.0) {
            return;
        }
        self.last_basis_ts = t_common;
        self.basis_hist.push_back((t_common, (em / hm - 1.0) * 1e4));
        while self
            .basis_hist
            .front()
            .is_some_and(|(t, _)| t_common - *t > cfg.basis_window_sec)
        {
            self.basis_hist.pop_front();
        }
    }

    /// Warm the structural basis from a recorded `premium_mean_bps` sample (startup only).
    pub fn seed_basis(&mut self, bps: f64, now: f64) {
        if bps.is_finite() {
            self.basis_hist.push_back((now, bps));
            self.last_basis_ts = now;
        }
    }

    /// Median structural basis (Entropy relative to Hedge) in bps.
    pub fn basis_bps(&self) -> Option<f64> {
        if self.basis_hist.is_empty() {
            return None;
        }
        let mut v: Vec<f64> = self.basis_hist.iter().map(|(_, b)| *b).collect();
        v.sort_by(f64::total_cmp);
        let n = v.len();
        Some(if n % 2 == 1 {
            v[n / 2]
        } else {
            (v[n / 2 - 1] + v[n / 2]) / 2.0
        })
    }

    /// Basis expressed with the leader in the numerator (and the matching structural median).
    pub fn basis_lf(&self, leader: VenueId) -> Option<(f64, f64)> {
        let b = self.basis_bps()?;
        match leader {
            VenueId::Entropy => {
                let (e, h) = (self.latest(VenueId::Entropy)?, self.latest(VenueId::Hedge)?);
                Some(((e.mid() / h.mid() - 1.0) * 1e4, b))
            }
            VenueId::Hedge => {
                let (e, h) = (self.latest(VenueId::Entropy)?, self.latest(VenueId::Hedge)?);
                // Exact reciprocal conversion of the structural median.
                let b_lf = (1.0 / (1.0 + b / 1e4) - 1.0) * 1e4;
                Some(((h.mid() / e.mid() - 1.0) * 1e4, b_lf))
            }
        }
    }

    /// Residual dislocation for side `d` with `leader` as the leading venue.
    pub fn disloc_bps(&self, leader: VenueId, d: i32) -> Option<f64> {
        let (now, base) = self.basis_lf(leader)?;
        Some(d as f64 * (now - base))
    }

    /// Recompute CCF/LLR/volatility over the stats window on the exchange-time aligned grid ending
    /// at `min(latest_E.ts, latest_H.ts)` (so slower feed arrival never induces fake lead/lag).
    pub fn refresh(&mut self, cfg: &LeadLagConf, now: f64) {
        self.last_refresh = now;
        self.refresh_feed_age_stats();
        let (Some(le_s), Some(lh_s)) = (self.latest(VenueId::Entropy), self.latest(VenueId::Hedge))
        else {
            self.stats.grid_samples = 0;
            return;
        };
        let grid_end = le_s.ts.min(lh_s.ts);
        let source = PriceSource::parse(&cfg.price_source);
        let dt = (cfg.grid_ms as f64 / 1000.0).max(0.001);
        let lmax = ((cfg.max_lag_sec / dt).ceil() as usize).max(1);
        let start = grid_end - cfg.stats_window_sec;
        let n = (((grid_end - start) / dt).floor() as usize).saturating_add(1);
        if n < lmax + 4 {
            self.stats.grid_samples = 0;
            return;
        }
        // One forward pass per venue (O(n + len)) instead of a linear backward scan per grid point.
        let pe = grid_prices(&self.entropy, source, start, dt, n);
        let ph = grid_prices(&self.hedge, source, start, dt, n);
        // Forward-fill; require both venues to have started.
        let first = pe
            .iter()
            .zip(ph.iter())
            .position(|(a, b)| a.is_some() && b.is_some());
        let Some(first) = first else {
            self.stats.grid_samples = 0;
            return;
        };
        let (mut le, mut lh) = (pe[first].unwrap(), ph[first].unwrap());
        let mut re = Vec::new();
        let mut rh = Vec::new();
        for k in first + 1..n {
            let prev_le = le;
            let prev_lh = lh;
            if let Some(x) = pe[k] {
                le = x;
            }
            if let Some(x) = ph[k] {
                lh = x;
            }
            re.push((le / prev_le - 1.0) * 1e4);
            rh.push((lh / prev_lh - 1.0) * 1e4);
        }
        self.stats.grid_samples = re.len();
        if re.len() <= lmax {
            return;
        }
        let (mut s_eh, mut s_he) = (0.0, 0.0);
        let (mut peak_eh, mut peak_he) = (f64::NEG_INFINITY, f64::NEG_INFINITY);
        let (mut lag_eh, mut lag_he) = (0usize, 0usize);
        for l in 1..=lmax {
            if re.len() <= l {
                break;
            }
            let rho_eh = pearson(&re[..re.len() - l], &rh[l..]);
            let rho_he = pearson(&rh[..rh.len() - l], &re[l..]);
            if rho_eh > 0.0 {
                s_eh += rho_eh;
            }
            if rho_he > 0.0 {
                s_he += rho_he;
            }
            if rho_eh > peak_eh {
                peak_eh = rho_eh;
                if rho_eh > 0.0 {
                    lag_eh = l;
                }
            }
            if rho_he > peak_he {
                peak_he = rho_he;
                if rho_he > 0.0 {
                    lag_he = l;
                }
            }
        }
        self.stats.llr_eh = (s_eh + LLR_EPS) / (s_he + LLR_EPS);
        self.stats.llr_he = (s_he + LLR_EPS) / (s_eh + LLR_EPS);
        self.stats.rho_peak_eh = if peak_eh.is_finite() { peak_eh } else { 0.0 };
        self.stats.rho_peak_he = if peak_he.is_finite() { peak_he } else { 0.0 };
        self.stats.lag_eh_sec = lag_eh as f64 * dt;
        self.stats.lag_he_sec = lag_he as f64 * dt;
        self.stats.vol_entropy_bps = vol_scaled(&re, cfg.impulse_window_sec, dt);
        self.stats.vol_hedge_bps = vol_scaled(&rh, cfg.impulse_window_sec, dt);
        self.stats.basis_samples = self.basis_hist.len();
        self.stats.basis_bps = self.basis_bps().unwrap_or(0.0);
        if let Some(e) = self.latest(VenueId::Entropy) {
            self.stats.spread_entropy_bps = e.spread_bps();
        }
        if let Some(h) = self.latest(VenueId::Hedge) {
            self.stats.spread_hedge_bps = h.spread_bps();
        }
        self.refresh_empirical(cfg);
    }

    /// The direction whose empirical sample set is currently relevant: the decided leader when there is
    /// one, otherwise the LLR-dominant direction (so a direction that failed the empirical gate can still
    /// accumulate fresh probes and recover instead of dead-locking with `stats.leader == None`).
    fn empirical_direction(&self) -> VenueId {
        self.stats.leader.unwrap_or(if self.stats.llr_eh >= self.stats.llr_he {
            VenueId::Entropy
        } else {
            VenueId::Hedge
        })
    }

    /// Shrunk empirical beta / hit rate / lag from settled impulse events of ONE direction only.
    fn refresh_empirical(&mut self, cfg: &LeadLagConf) {
        let dir = self.empirical_direction();
        let samples: Vec<Event> = self
            .events
            .iter()
            .filter(|e| e.leader == dir)
            .copied()
            .collect();
        let n = samples.len();
        self.stats.impulse_samples = n;
        if n == 0 {
            self.stats.beta = cfg.prior_beta;
            self.stats.hit_rate = 0.0;
            self.stats.tau_lag_sec = 0.0;
            return;
        }
        let mut betas: Vec<f64> = samples.iter().map(|e| e.beta).collect();
        betas.sort_by(f64::total_cmp);
        let med = if n % 2 == 1 {
            betas[n / 2]
        } else {
            (betas[n / 2 - 1] + betas[n / 2]) / 2.0
        };
        let emp = med.clamp(0.0, cfg.beta_cap);
        let w = (n as f64 / cfg.min_impulse_samples.max(1) as f64).min(1.0);
        self.stats.beta = w * emp + (1.0 - w) * cfg.prior_beta;
        self.stats.beta = self.stats.beta.clamp(0.0, cfg.beta_cap);
        let hits = samples.iter().filter(|e| e.hit).count() as f64;
        self.stats.hit_rate = hits / n as f64;
        let mut taus: Vec<f64> = samples.iter().filter(|e| e.hit).map(|e| e.tau).collect();
        self.stats.tau_lag_sec = 0.0;
        if !taus.is_empty() {
            taus.sort_by(f64::total_cmp);
            let m = taus.len();
            self.stats.tau_lag_sec = if m % 2 == 1 {
                taus[m / 2]
            } else {
                (taus[m / 2 - 1] + taus[m / 2]) / 2.0
            };
        }
    }

    /// Register a new impulse probe when the relevant leader moved enough with a residual dislocation.
    /// Uses exchange time (`latest(leader).ts`, fallback recv) so feed-age offset does not forge probes.
    #[allow(clippy::neg_cmp_op_on_partial_ord)] // a NaN reference price must not register a probe
    fn register_probe(&mut self, cfg: &LeadLagConf, source: PriceSource) {
        if !self.warm(cfg) {
            return;
        }
        let leader = self.empirical_direction();
        let follower = leader.other();
        let Some(ls) = self.latest(leader) else {
            return;
        };
        let t0 = ls.ts;
        if t0 - self.last_probe_ts < (cfg.empirical_horizon_sec * 0.25).max(0.2) {
            return;
        }
        let Some(prev) = self.price_at(leader, t0 - cfg.impulse_window_sec, source) else {
            return;
        };
        let cur = ls.px(source);
        if !(prev > 0.0) {
            return;
        }
        let mv = (cur / prev - 1.0) * 1e4;
        let dir = if mv > 0.0 {
            1
        } else if mv < 0.0 {
            -1
        } else {
            return;
        };
        let impulse_bps = mv.abs();
        if impulse_bps < cfg.min_impulse_bps {
            return;
        }
        let vol_lead = match leader {
            VenueId::Entropy => self.stats.vol_entropy_bps,
            VenueId::Hedge => self.stats.vol_hedge_bps,
        };
        let sigma = vol_lead.max(cfg.vol_floor_bps);
        let zscore = if sigma > 0.0 {
            impulse_bps / sigma
        } else {
            0.0
        };
        if cfg.min_impulse_zscore > 0.0 && !(zscore >= cfg.min_impulse_zscore) {
            return;
        }
        let Some(disloc) = self.disloc_bps(leader, dir) else {
            return;
        };
        if !(disloc >= cfg.min_disloc_bps) {
            return;
        }
        let Some(fs) = self.latest(follower) else {
            return;
        };
        let follower_spread_bps = fs.spread_bps();
        // Round trip on the follower: one spread cross + BOTH taker fees (the old model omitted the fees
        // and over-estimated the hit rate, notably on the higher-fee HL side).
        let cost_bps =
            follower_spread_bps + cfg.latency_slip_buffer_bps + 2.0 * self.fee_bps(follower);
        let exec_latency_sec = self.exec_latency_sec(leader, cfg);
        let t_entry = t0 + exec_latency_sec;
        self.last_probe_ts = t0;
        self.probes.push_back(Probe {
            t0,
            leader,
            dir,
            impulse_bps,
            zscore,
            disloc_bps: disloc,
            follower,
            follower_spread_bps,
            // If follower's exchange time already reached `t0`, snapshot at `t0`; otherwise settle
            // `follow0` once follower's exchange timeline reaches `t0` in `update_probes`.
            follow0: if fs.ts >= t0 - 1e-9 {
                self.price_at(follower, t0, source).unwrap_or(0.0)
            } else {
                0.0
            },
            exec_latency_sec,
            // Realistic entry fill price at `t0 + exec_latency_sec`, anchored once follower reaches `t_entry`.
            follow_entry: if fs.ts >= t_entry - 1e-9 {
                self.price_at(follower, t_entry, source).unwrap_or(0.0)
            } else {
                0.0
            },
            cost_bps,
            tau: None,
        });
    }

    /// Track and settle impulse probes on the follower's exchange timeline.
    /// Catch-up lag `tau` is measured from `t0`, while empirical `beta` and `hit` are measured from
    /// realistic fill time `t0 + exec_latency_sec` to `t0 + horizon`.
    /// Returns the CSV event rows for probes that settled on this update.
    fn update_probes(&mut self, cfg: &LeadLagConf, source: PriceSource) -> Vec<EventRow> {
        let horizon = cfg.empirical_horizon_sec;
        let lat_e = self.latest(VenueId::Entropy);
        let lat_h = self.latest(VenueId::Hedge);
        let mut done: Vec<Event> = Vec::new();
        let mut rows: Vec<EventRow> = Vec::new();
        let mut settled_idx: Vec<bool> = Vec::with_capacity(self.probes.len());
        for i in 0..self.probes.len() {
            let p_follower = self.probes[i].follower;
            let f_lat = match p_follower {
                VenueId::Entropy => lat_e,
                VenueId::Hedge => lat_h,
            };
            let Some(f_lat) = f_lat else {
                settled_idx.push(false);
                continue;
            };
            let t_f = f_lat.ts;
            let p_t0 = self.probes[i].t0;
            let t_entry = p_t0 + self.probes[i].exec_latency_sec;
            // Anchor `follow0` once follower's exchange timeline reaches `t0`.
            if self.probes[i].follow0 <= 0.0 && t_f >= p_t0 - 1e-9 {
                if let Some(p0) = self.price_at(p_follower, p_t0, source) {
                    self.probes[i].follow0 = p0;
                }
            }
            // Anchor realistic fill price `follow_entry` once follower reaches `t0 + exec_latency_sec`.
            if self.probes[i].follow_entry <= 0.0 && t_f >= t_entry - 1e-9 {
                if let Some(pe) = self.price_at(p_follower, t_entry, source) {
                    self.probes[i].follow_entry = pe;
                }
            }
            let p = &mut self.probes[i];
            if p.follow0 <= 0.0 {
                settled_idx.push(false);
                continue;
            }
            let fpx = f_lat.px(source);
            let raw_from_t0 = p.dir as f64 * (fpx / p.follow0 - 1.0) * 1e4;
            if p.tau.is_none() && t_f >= p.t0 && raw_from_t0 >= 0.5 * p.disloc_bps.max(1.0) {
                p.tau = Some((t_f - p.t0).max(0.0));
            }
            if t_f - p.t0 >= horizon {
                let entry_ref = if p.follow_entry > 0.0 { p.follow_entry } else { p.follow0 };
                let raw_at_entry_bps = p.dir as f64 * (entry_ref / p.follow0 - 1.0) * 1e4;
                let post_lat_raw = p.dir as f64 * (fpx / entry_ref - 1.0) * 1e4;
                let beta = (post_lat_raw / p.disloc_bps.max(1.0)).clamp(-0.5, 1.5);
                let hit = post_lat_raw > p.cost_bps;
                done.push(Event {
                    leader: p.leader,
                    beta,
                    hit,
                    tau: p.tau.unwrap_or(horizon),
                });
                rows.push(EventRow {
                    t0_ex: p.t0,
                    leader: p.leader.key().to_string(),
                    dir: p.dir,
                    impulse_bps: p.impulse_bps,
                    zscore: p.zscore,
                    disloc_bps: p.disloc_bps,
                    follower_spread_bps: p.follower_spread_bps,
                    cost_bps: p.cost_bps,
                    exec_latency_ms: p.exec_latency_sec * 1000.0,
                    tau_ms: p.tau.map(|t| t * 1000.0),
                    raw_at_entry_bps,
                    post_lat_bps: post_lat_raw,
                    beta,
                    hit,
                });
                settled_idx.push(true);
            } else {
                settled_idx.push(false);
            }
        }
        let mut k = 0usize;
        self.probes.retain(|_| {
            let keep = !settled_idx[k];
            k += 1;
            keep
        });
        for e in done {
            self.events.push_back(e);
            while self.events.len() > cfg.empirical_max_events.max(1) as usize {
                self.events.pop_front();
            }
        }
        rows
    }

    /// `true` when the statistical window and the basis window are warm.
    pub fn warm(&self, cfg: &LeadLagConf) -> bool {
        self.stats.grid_samples >= cfg.min_grid_samples.max(1) as usize
            && self.stats.basis_samples >= cfg.min_basis_samples.max(1) as usize
    }

    /// Does direction `leader` pass the empirical gates?
    pub fn direction_ok(&self, cfg: &LeadLagConf, leader: VenueId) -> bool {
        let (llr, rho) = match leader {
            VenueId::Entropy => (self.stats.llr_eh, self.stats.rho_peak_eh),
            VenueId::Hedge => (self.stats.llr_he, self.stats.rho_peak_he),
        };
        if !(llr >= cfg.min_llr && rho >= cfg.min_lead_corr) {
            return false;
        }
        if cfg.require_empirical_edge {
            if !self.warm(cfg) {
                return false;
            }
            if self.stats.impulse_samples >= cfg.min_impulse_samples.max(1) as usize
                && (self.stats.beta < cfg.min_follow_beta || self.stats.hit_rate < cfg.min_hit_rate)
            {
                return false;
            }
        }
        true
    }

    /// Decide (or keep) the leader. `prev` is the previous decision; hysteresis applies in Auto.
    pub fn choose_leader(&mut self, cfg: &LeadLagConf, prev: Option<VenueId>) -> Option<VenueId> {
        if !cfg.require_empirical_edge
            && !self.warm(cfg)
            && LeaderMode::parse(&cfg.leader_mode) != LeaderMode::Auto
        {
            // fixed mode without the empirical gate: the earlier decision is fine from the first tick
        }
        let mode = LeaderMode::parse(&cfg.leader_mode);
        let e_ok = self.direction_ok(cfg, VenueId::Entropy);
        let h_ok = self.direction_ok(cfg, VenueId::Hedge);
        let chosen = match mode {
            LeaderMode::Entropy => {
                if cfg.require_empirical_edge {
                    if e_ok {
                        Some(VenueId::Entropy)
                    } else {
                        None
                    }
                } else {
                    Some(VenueId::Entropy)
                }
            }
            LeaderMode::Hedge => {
                if cfg.require_empirical_edge {
                    if h_ok {
                        Some(VenueId::Hedge)
                    } else {
                        None
                    }
                } else {
                    Some(VenueId::Hedge)
                }
            }
            LeaderMode::Auto => {
                if cfg.require_empirical_edge && !self.warm(cfg) {
                    None
                } else {
                    let floor = cfg.min_llr * (1.0 + SWITCH_MARGIN);
                    let e_switch = match prev {
                        Some(VenueId::Hedge) => self.stats.llr_eh >= floor,
                        _ => true,
                    };
                    let h_switch = match prev {
                        Some(VenueId::Entropy) => self.stats.llr_he >= floor,
                        _ => true,
                    };
                    let e = e_ok && e_switch;
                    let h = h_ok && h_switch;
                    match (e, h) {
                        (true, true) => {
                            if self.stats.llr_eh >= self.stats.llr_he {
                                Some(VenueId::Entropy)
                            } else {
                                Some(VenueId::Hedge)
                            }
                        }
                        (true, false) => Some(VenueId::Entropy),
                        (false, true) => Some(VenueId::Hedge),
                        (false, false) => None,
                    }
                }
            }
        };
        // Role changes only while flat; the caller enforces that by passing `prev = None` when in position.
        self.stats.leader = chosen;
        chosen
    }

}

/// Forward-fill one venue's samples onto the `[start, start + (n-1)*dt]` grid in a single pass.
/// Grid points before the venue's first sample stay `None` (no backward fill).
fn grid_prices(
    q: &VecDeque<BookSample>,
    source: PriceSource,
    start: f64,
    dt: f64,
    n: usize,
) -> Vec<Option<f64>> {
    let mut out = Vec::with_capacity(n);
    let mut last: Option<f64> = None;
    let mut i = 0usize;
    for k in 0..n {
        let t = start + k as f64 * dt;
        while i < q.len() && q[i].ts <= t + 1e-9 {
            last = Some(q[i].px(source));
            i += 1;
        }
        out.push(last);
    }
    out
}

fn pearson(a: &[f64], b: &[f64]) -> f64 {
    let n = a.len().min(b.len());
    if n == 0 {
        return 0.0;
    }
    let (mut sa, mut sb) = (0.0, 0.0);
    for i in 0..n {
        sa += a[i];
        sb += b[i];
    }
    let (ma, mb) = (sa / n as f64, sb / n as f64);
    let (mut cov, mut va, mut vb) = (0.0, 0.0, 0.0);
    for i in 0..n {
        let (da, db) = (a[i] - ma, b[i] - mb);
        cov += da * db;
        va += da * da;
        vb += db * db;
    }
    if va < 1e-12 || vb < 1e-12 {
        0.0
    } else {
        cov / (va.sqrt() * vb.sqrt())
    }
}

/// `std(returns over the whole stats window) * sqrt(horizon / dt)`.
///
/// The standard deviation MUST come from the full stats window. Taking it over the last
/// `horizon/dt` returns makes the measure degenerate: for a single jump `X` in `k` returns,
/// `std * sqrt(k) == |X|`, so the Z-score is always exactly 1.0 and no impulse can pass a 1.5 gate.
fn vol_scaled(rets: &[f64], horizon_sec: f64, dt: f64) -> f64 {
    if rets.len() < 2 {
        return 0.0;
    }
    let mean = rets.iter().sum::<f64>() / rets.len() as f64;
    let var = rets.iter().map(|r| (r - mean) * (r - mean)).sum::<f64>() / (rets.len() - 1) as f64;
    var.max(0.0).sqrt() * (horizon_sec / dt).max(1.0).sqrt()
}

fn percentile_ms(q: &VecDeque<f64>, p: f64) -> f64 {
    if q.is_empty() {
        return 0.0;
    }
    let mut v: Vec<f64> = q.iter().copied().collect();
    v.sort_by(f64::total_cmp);
    let idx = ((v.len() - 1) as f64 * p).round() as usize;
    v[idx.min(v.len() - 1)]
}
