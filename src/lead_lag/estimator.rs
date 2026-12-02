//! Lead-lag estimator: ring buffers, structural basis, grid CCF/LLR, impulse follow-through tracker.
//!
//! Everything here is synchronous and allocation-bounded: [`LeadLagEstimator::on_book`] is called from the
//! feeds' notify callback (no `await`, no `RefCell` borrow held by the caller).

use std::collections::VecDeque;

use crate::config::LeadLagConf;
use crate::venue::VenueId;

use super::{BookSample, LeaderMode, PriceSource};

/// Hard cap on stored samples per venue (memory guard; window pruning is the usual bound).
pub const MAX_SAMPLES: usize = 20_000;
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
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Probe {
    t0: f64,
    dir: i32,
    disloc_bps: f64,
    follower: VenueId,
    follow0: f64,
    cost_bps: f64,
    tau: Option<f64>,
}

#[derive(Debug, Clone, Copy)]
struct Event {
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
}

impl LeadLagEstimator {
    pub fn new() -> Self {
        Self::default()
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

    /// Newest sample at or before `ts` (fallback: the oldest sample, so a short history still answers).
    pub fn price_at(&self, v: VenueId, ts: f64, source: PriceSource) -> Option<f64> {
        let q = self.samples(v);
        for s in q.iter().rev() {
            if s.ts <= ts + 1e-9 {
                return Some(s.px(source));
            }
        }
        q.front().map(|s| s.px(source))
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
    pub fn on_book(&mut self, venue: VenueId, sample: BookSample, cfg: &LeadLagConf) {
        let source = PriceSource::parse(&cfg.price_source);
        {
            let q = self.samples_mut(venue);
            q.push_back(sample);
            let horizon = cfg.stats_window_sec.max(cfg.basis_window_sec) + 10.0;
            while q.front().is_some_and(|s| sample.ts - s.ts > horizon) || q.len() > MAX_SAMPLES {
                q.pop_front();
            }
        }
        self.push_basis(sample.ts, cfg);
        if sample.ts - self.last_refresh >= cfg.stats_refresh_sec {
            self.refresh(cfg, sample.ts);
        }
        self.update_probes(sample.ts, cfg, source);
        self.register_probe(sample.ts, cfg, source);
    }

    /// Recompute the structural basis. 1 Hz sampling of `(E/H - 1) * 1e4` (mid, like the recorder).
    fn push_basis(&mut self, now: f64, cfg: &LeadLagConf) {
        if now - self.last_basis_ts < 1.0 {
            return;
        }
        let (Some(e), Some(h)) = (self.latest(VenueId::Entropy), self.latest(VenueId::Hedge))
        else {
            return;
        };
        let (em, hm) = (e.mid(), h.mid());
        if !(em > 0.0 && hm > 0.0) {
            return;
        }
        self.last_basis_ts = now;
        self.basis_hist.push_back((now, (em / hm - 1.0) * 1e4));
        while self
            .basis_hist
            .front()
            .is_some_and(|(t, _)| now - *t > cfg.basis_window_sec)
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

    /// Recompute CCF/LLR/volatility over the stats window (forward-filled grid).
    pub fn refresh(&mut self, cfg: &LeadLagConf, now: f64) {
        self.last_refresh = now;
        let source = PriceSource::parse(&cfg.price_source);
        let dt = (cfg.grid_ms as f64 / 1000.0).max(0.001);
        let lmax = ((cfg.max_lag_sec / dt).ceil() as usize).max(1);
        let start = now - cfg.stats_window_sec;
        let n = (((now - start) / dt).floor() as usize).saturating_add(1);
        if n < lmax + 4 {
            self.stats.grid_samples = 0;
            return;
        }
        let mut pe = Vec::with_capacity(n);
        let mut ph = Vec::with_capacity(n);
        for k in 0..n {
            let t = start + k as f64 * dt;
            pe.push(self.price_at(VenueId::Entropy, t, source));
            ph.push(self.price_at(VenueId::Hedge, t, source));
        }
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
                lag_eh = l;
            }
            if rho_he > peak_he {
                peak_he = rho_he;
                lag_he = l;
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

    /// Shrunk empirical beta / hit rate / lag from settled impulse events.
    fn refresh_empirical(&mut self, cfg: &LeadLagConf) {
        let n = self.events.len();
        self.stats.impulse_samples = n;
        if n == 0 {
            self.stats.beta = cfg.prior_beta;
            self.stats.hit_rate = 0.0;
            self.stats.tau_lag_sec = 0.0;
            return;
        }
        let mut betas: Vec<f64> = self.events.iter().map(|e| e.beta).collect();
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
        let hits = self.events.iter().filter(|e| e.hit).count() as f64;
        self.stats.hit_rate = hits / n as f64;
        let mut taus: Vec<f64> = self
            .events
            .iter()
            .filter(|e| e.hit)
            .map(|e| e.tau)
            .collect();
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

    /// Register a new impulse probe when the (current) leader moved enough with a residual dislocation.
    #[allow(clippy::neg_cmp_op_on_partial_ord)] // a NaN reference price must not register a probe
    fn register_probe(&mut self, now: f64, cfg: &LeadLagConf, source: PriceSource) {
        let Some(leader) = self.stats.leader else {
            return;
        };
        let follower = leader.other();
        if now - self.last_probe_ts < (cfg.empirical_horizon_sec * 0.25).max(0.2) {
            return;
        }
        let Some(prev) = self.price_at(leader, now - cfg.impulse_window_sec, source) else {
            return;
        };
        let Some(cur) = self.latest(leader).map(|s| s.px(source)) else {
            return;
        };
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
        if mv.abs() < cfg.min_impulse_bps {
            return;
        }
        let Some(disloc) = self.disloc_bps(leader, dir) else {
            return;
        };
        if disloc < cfg.min_disloc_bps * 0.5 {
            return;
        }
        let Some(fs) = self.latest(follower) else {
            return;
        };
        let cost_bps = fs.spread_bps() + cfg.latency_slip_buffer_bps;
        self.last_probe_ts = now;
        self.probes.push_back(Probe {
            t0: now,
            dir,
            disloc_bps: disloc.max(1.0),
            follower,
            follow0: fs.px(source),
            cost_bps,
            tau: None,
        });
    }

    /// Track and settle impulse probes (also records the first time >= 50% of the dislocation is captured).
    fn update_probes(&mut self, now: f64, cfg: &LeadLagConf, source: PriceSource) {
        let horizon = cfg.empirical_horizon_sec;
        let px_e = self.latest(VenueId::Entropy).map(|s| s.px(source));
        let px_h = self.latest(VenueId::Hedge).map(|s| s.px(source));
        let mut done: Vec<Event> = Vec::new();
        for p in self.probes.iter_mut() {
            let fpx = match p.follower {
                VenueId::Entropy => px_e,
                VenueId::Hedge => px_h,
            };
            let Some(fpx) = fpx else { break };
            if p.follow0 <= 0.0 {
                continue;
            }
            let raw = p.dir as f64 * (fpx / p.follow0 - 1.0) * 1e4;
            if p.tau.is_none() && raw >= 0.5 * p.disloc_bps {
                p.tau = Some(now - p.t0);
            }
            if now - p.t0 >= horizon {
                let beta = (raw / p.disloc_bps.max(1.0)).clamp(-0.5, 1.5);
                done.push(Event {
                    beta,
                    hit: raw > p.cost_bps,
                    tau: p.tau.unwrap_or(horizon),
                });
            }
        }
        self.probes.retain(|p| now - p.t0 < horizon);
        for e in done {
            self.events.push_back(e);
            while self.events.len() > cfg.empirical_max_events.max(1) as usize {
                self.events.pop_front();
            }
        }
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

    /// Rolling volatility of one venue over `window_sec`, in bps (grid returns rescaled by sqrt(W/dt)).
    pub fn vol_bps(&self, v: VenueId, source: PriceSource, window_sec: f64, grid_ms: i64) -> f64 {
        let dt = (grid_ms as f64 / 1000.0).max(0.001);
        let latest = match self.latest(v) {
            Some(s) => s.ts,
            None => return 0.0,
        };
        let start = latest - window_sec;
        let n = ((window_sec / dt).floor() as usize).max(2);
        let mut prices = Vec::with_capacity(n);
        for k in 0..=n {
            if let Some(p) = self.price_at(v, start + k as f64 * dt, source) {
                prices.push(p);
            }
        }
        let rets: Vec<f64> = prices
            .windows(2)
            .map(|w| (w[1] / w[0] - 1.0) * 1e4)
            .collect();
        vol_scaled(&rets, window_sec, dt)
    }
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

/// `std(returns) * sqrt(window / dt)`.
fn vol_scaled(rets: &[f64], window_sec: f64, dt: f64) -> f64 {
    let step = ((window_sec / dt).round() as usize)
        .max(1)
        .min(rets.len().max(1));
    let tail = &rets[rets.len().saturating_sub(step)..];
    if tail.len() < 2 {
        return 0.0;
    }
    let mean = tail.iter().sum::<f64>() / tail.len() as f64;
    let var = tail.iter().map(|r| (r - mean) * (r - mean)).sum::<f64>() / (tail.len() - 1) as f64;
    var.max(0.0).sqrt() * (window_sec / dt).max(1.0).sqrt()
}
