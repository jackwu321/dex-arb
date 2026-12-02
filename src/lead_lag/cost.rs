//! Fee and real L2 depth model. The follower's bid and ask ladders are walked on BOTH the entry and the
//! exit side, so the half-spread and the depth impact are charged exactly once.

use crate::book::walk_depth;
use crate::config::LeadLagConf;
use crate::pyfmt::floor_step;

use super::{CostBreakdown, LeadLagPlan, SkipReason};

/// Inputs of one sizing decision.
pub struct CostParams<'a> {
    pub cfg: &'a LeadLagConf,
    /// +1 long follower, -1 short follower
    pub side: i32,
    /// follower asks (ascending price)
    pub asks: &'a [(f64, f64)],
    /// follower bids (descending price)
    pub bids: &'a [(f64, f64)],
    pub entry_fee_bps: f64,
    pub exit_fee_bps: f64,
    /// shrunk empirical capture ratio
    pub beta: f64,
    /// residual dislocation for `side` (bps, > 0)
    pub disloc_bps: f64,
    /// USD cap of this order: min(max_order_notional_usd, remaining position headroom, dynamic cap)
    pub notional_cap: f64,
    pub size_step: f64,
    pub min_base: f64,
    pub min_notional: f64,
    pub px_round: &'a dyn Fn(f64, bool) -> f64,
}

struct Eval {
    cost: CostBreakdown,
    marginal_px: f64,
}

/// Plan a follower IOC. Returns `(None, reason)` when the trade cannot clear
/// `min_net_edge_bps` after real depth, fees and the latency buffer.
#[allow(clippy::neg_cmp_op_on_partial_ord)] // NaN prices must be rejected, not silently accepted
pub fn plan_lead_lag(p: &CostParams) -> (Option<LeadLagPlan>, SkipReason) {
    let cfg = p.cfg;
    if p.side != 1 && p.side != -1 {
        return (None, SkipReason::NoImpulse);
    }
    if p.asks.is_empty() || p.bids.is_empty() {
        return (None, SkipReason::NoDepth);
    }
    let (best_bid, best_ask) = (p.bids[0].0, p.asks[0].0);
    if !(best_bid > 0.0 && best_ask > best_bid) {
        return (None, SkipReason::NoDepth);
    }
    let fin = p.entry_fee_bps / 1e4;
    let fout = p.exit_fee_bps / 1e4;
    let buf = cfg.latency_slip_buffer_bps / 1e4;
    let min_edge = cfg.min_net_edge_bps / 1e4;
    let beta = p.beta.clamp(0.0, cfg.beta_cap);
    let mu = beta * p.disloc_bps / 1e4;
    if !mu.is_finite() || mu <= 0.0 {
        return (None, SkipReason::LowDislocation);
    }

    // Economic per-unit limit: beyond this price the trade no longer clears the net-edge floor.
    let econ = if p.side == 1 {
        let den = 1.0 + fin + buf + min_edge;
        if den <= 0.0 {
            return (None, SkipReason::InsufficientNetEdge);
        }
        best_bid * (1.0 + mu) * (1.0 - fout) / den
    } else {
        let den = 1.0 - fin - buf - min_edge;
        if den <= 0.0 {
            return (None, SkipReason::InsufficientNetEdge);
        }
        best_ask * (1.0 - mu) * (1.0 + fout) / den
    };
    if !(econ > 0.0) {
        return (None, SkipReason::InsufficientNetEdge);
    }

    // Profitable size: sum of the entry side that is still inside the economic limit.
    let q_prof: f64 = if p.side == 1 {
        let mut q = 0.0;
        for &(px, sz) in p.asks {
            if px > econ {
                break;
            }
            q += sz;
        }
        q
    } else {
        let mut q = 0.0;
        for &(px, sz) in p.bids {
            if px < econ {
                break;
            }
            q += sz;
        }
        q
    };
    if q_prof <= 0.0 {
        return (None, SkipReason::InsufficientNetEdge);
    }
    let entry_levels: &[(f64, f64)] = if p.side == 1 { p.asks } else { p.bids };
    let exit_levels: &[(f64, f64)] = if p.side == 1 { p.bids } else { p.asks };
    let top_px = entry_levels[0].0;
    let q_exit: f64 = exit_levels.iter().map(|(_, s)| *s).sum();
    let take = cfg.take_fraction.clamp(0.0, 1.0);
    let mut qty = q_prof * take;
    if p.notional_cap > 0.0 {
        qty = qty.min(p.notional_cap / top_px);
    }
    qty = qty.min(q_exit * take);
    qty = floor_step(qty, p.size_step);
    if qty <= 0.0 || qty < p.min_base {
        return (None, SkipReason::BelowMinNotional);
    }

    // Shrink until the REAL round-trip edge clears the floor (depth cost is monotone in size).
    let mut eval: Option<Eval> = None;
    for _ in 0..12 {
        if qty <= 0.0 || qty < p.min_base {
            break;
        }
        if let Some(e) = eval_size(p, qty, entry_levels, exit_levels, fin, fout, buf, mu) {
            if e.cost.net_bps >= cfg.min_net_edge_bps && qty * e.cost.entry_vwap >= p.min_notional {
                eval = Some(e);
                break;
            }
            if qty * e.cost.entry_vwap < p.min_notional {
                return (None, SkipReason::BelowMinNotional);
            }
        }
        qty = floor_step(qty * 0.5, p.size_step);
    }
    let Some(e) = eval else {
        return (None, SkipReason::InsufficientNetEdge);
    };
    let limit_px = if p.side == 1 {
        let raw = (e.marginal_px * (1.0 + cfg.entry_slippage_bps / 1e4)).min(econ);
        (p.px_round)(raw, false)
    } else {
        let raw = (e.marginal_px * (1.0 - cfg.entry_slippage_bps / 1e4)).max(econ);
        (p.px_round)(raw, true)
    };
    if !(limit_px > 0.0) {
        return (None, SkipReason::InsufficientNetEdge);
    }
    (
        Some(LeadLagPlan {
            side: p.side,
            qty,
            limit_px,
            cost: e.cost,
        }),
        SkipReason::NoImpulse, // unused on success; callers check the Option
    )
}

fn depth_ok(levels: &[(f64, f64)], qty: f64) -> bool {
    levels.iter().map(|(_, s)| *s).sum::<f64>() + 1e-12 >= qty
}

fn eval_size(
    p: &CostParams,
    qty: f64,
    entry_levels: &[(f64, f64)],
    exit_levels: &[(f64, f64)],
    fin: f64,
    fout: f64,
    buf: f64,
    mu: f64,
) -> Option<Eval> {
    if qty <= 0.0 || !depth_ok(entry_levels, qty) || !depth_ok(exit_levels, qty) {
        return None;
    }
    let (marginal_px, entry_notional) = walk_depth(entry_levels, qty);
    let (_, exit_notional) = walk_depth(exit_levels, qty);
    let p_in = entry_notional / qty;
    let p_out0 = exit_notional / qty;
    if !(p_in > 0.0 && p_out0 > 0.0) {
        return None;
    }
    let net_usd = if p.side == 1 {
        let proj = p_out0 * (1.0 + mu);
        qty * (proj * (1.0 - fout) - p_in * (1.0 + fin) - p_in * buf)
    } else {
        let proj = p_out0 * (1.0 - mu);
        qty * (p_in * (1.0 - fin) - proj * (1.0 + fout) - p_in * buf)
    };
    let net_bps = net_usd / (qty * p_in) * 1e4;
    let book_rt_cost_bps = if p.side == 1 {
        (p_in / p_out0 - 1.0) * 1e4
    } else {
        (p_out0 / p_in - 1.0) * 1e4
    };
    Some(Eval {
        marginal_px,
        cost: CostBreakdown {
            entry_vwap: p_in,
            exit_vwap_now: p_out0,
            book_rt_cost_bps,
            entry_fee_bps: p.entry_fee_bps,
            exit_fee_bps: p.exit_fee_bps,
            expected_move_bps: mu * 1e4,
            net_usd,
            net_bps,
        },
    })
}

/// Executable net PnL (bps) of closing `qty` now, after both fees. Insufficient depth uses the marginal
/// price of the available levels (conservative for a reduce-only IOC that would partly cancel).
pub fn mark_net_bps(
    side: i32,
    entry_px: f64,
    qty: f64,
    entry_fee_bps: f64,
    exit_fee_bps: f64,
    bids: &[(f64, f64)],
    asks: &[(f64, f64)],
) -> f64 {
    if qty <= 0.0 || entry_px <= 0.0 {
        return 0.0;
    }
    let levels: &[(f64, f64)] = if side == 1 { bids } else { asks };
    if levels.is_empty() {
        return 0.0;
    }
    let (marginal, notional) = walk_depth(levels, qty);
    let filled: f64 = levels.iter().map(|(_, s)| *s).sum::<f64>().min(qty);
    let exit_vwap = if filled > 0.0 {
        notional / filled
    } else {
        marginal
    };
    let gross = side as f64 * (exit_vwap / entry_px - 1.0) * 1e4;
    gross - entry_fee_bps - exit_fee_bps
}
