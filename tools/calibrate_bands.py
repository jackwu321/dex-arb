#!/usr/bin/env python3
"""Calibrate two-leg arbitrage bands from recorded 1-minute orderbook CSVs.

Python standard library only. Reads `minutes-L-<SYM>.csv` files, replays the
engine's causal rolling-median midline, evaluates executable excursions
(`sell_edge_max_bps`, `buy_edge_max_bps`) across candidate bands B, estimates
round-trip opportunities/day and expected net capture/day, ranks symbols, and
writes a report + per-symbol YAML threshold snippets into `calib/` (git-excluded).
"""

from __future__ import annotations

import argparse
from collections import deque
import csv
from dataclasses import asdict, dataclass
import glob
import json
import math
import os
from pathlib import Path
import statistics
import sys
import urllib.error
import urllib.request


HL_INFO_URL = "https://api.hyperliquid.xyz/info"
MAD_TO_SIGMA = 1.4826


@dataclass(frozen=True)
class MinuteBar:
    ts: int
    prem_mean: float
    prem_close: float
    prem_std: float
    sell_edge_mean: float
    sell_edge_max: float
    buy_edge_mean: float
    buy_edge_max: float
    samples: int


@dataclass(frozen=True)
class WarmBar:
    ts: int
    midline: float
    sell_exc: float
    buy_exc: float
    abs_dev: float
    prem_std: float
    half_spread: float


@dataclass(frozen=True)
class BandEval:
    band_bps: float
    entries: int
    round_trips: int
    opp_per_day: float
    rt_per_day: float
    exit_side_bps: float
    net_rt_bps: float
    exp_net_bps_day: float
    exp_net_usd_day: float


@dataclass
class SymbolResult:
    symbol: str
    status: str  # SELECTED | BELOW_CUTOFF | EXCLUDED:<reason>
    growth_mode: bool | None
    entropy_fee_bps: float
    hedge_fee_bps: float
    fee_rt_bps: float
    warm_minutes: int
    span_hours: float
    med_dev_bps: float
    intrabar_sigma_bps: float
    sigma_noise_bps: float
    p50_half_spread_bps: float
    p99_exc_bps: float
    band_floor_bps: float
    band_star_bps: float | None
    opp_per_day: float
    rt_per_day: float
    net_rt_bps: float
    exp_net_bps_day: float
    exp_net_usd_day: float
    band_k: float | None
    band_min_bps: float | None
    band_max_bps: float | None
    sweep: list[BandEval]


def ceil_to_step(val: float, step: float) -> float:
    if step <= 0:
        raise ValueError("step must be > 0")
    units = math.ceil(val / step - 1e-12)
    return round(units * step, 6)


def exact_buy_excursion_bps(buy_edge_bps: float, midline_bps: float) -> float:
    """Invert `thresholds.rs::eff_threshold` for the buy-entropy side.

    Engine opens buy_entropy when `buy_edge >= (1 / (1 + (midline - B)/1e4) - 1) * 1e4`.
    Solving for B gives `midline - (1 / (1 + buy_edge/1e4) - 1) * 1e4`.
    """
    denom = 1.0 + buy_edge_bps / 1e4
    if denom <= 0.0:
        return -1e9
    implied_prem_bps = (1.0 / denom - 1.0) * 1e4
    return midline_bps - implied_prem_bps


def parse_minutes_csv(path: str | Path) -> list[MinuteBar]:
    bars: list[MinuteBar] = []
    with open(path, "r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            try:
                ts = int(row["minute_ts"])
                prem_mean = float(row["premium_mean_bps"])
                prem_close = float(row["premium_close_bps"])
                prem_std = float(row["premium_std_bps"])
                sell_edge_mean = float(row["sell_edge_mean_bps"])
                sell_edge_max = float(row["sell_edge_max_bps"])
                buy_edge_mean = float(row["buy_edge_mean_bps"])
                buy_edge_max = float(row["buy_edge_max_bps"])
                samples = int(row.get("samples", "0") or 0)
            except (KeyError, TypeError, ValueError):
                continue
            vals = (prem_mean, prem_close, prem_std, sell_edge_mean, sell_edge_max, buy_edge_mean, buy_edge_max)
            if not all(math.isfinite(v) for v in vals):
                continue
            bars.append(
                MinuteBar(
                    ts=ts,
                    prem_mean=prem_mean,
                    prem_close=prem_close,
                    prem_std=prem_std,
                    sell_edge_mean=sell_edge_mean,
                    sell_edge_max=sell_edge_max,
                    buy_edge_mean=buy_edge_mean,
                    buy_edge_max=buy_edge_max,
                    samples=samples,
                )
            )
    bars.sort(key=lambda b: b.ts)
    return bars


def compute_warm_series(
    bars: list[MinuteBar],
    midline_window_h: float = 24.0,
    min_warm_bars: int = 60,
) -> list[WarmBar]:
    """Replay the engine's causal rolling-median midline over 1-minute bars."""
    win: deque[tuple[int, float]] = deque()
    win_sec = midline_window_h * 3600.0
    out: list[WarmBar] = []
    for b in bars:
        win.append((b.ts, b.prem_mean))
        cutoff = b.ts - win_sec
        while win and win[0][0] < cutoff:
            win.popleft()
        if len(win) < min_warm_bars:
            continue
        mid = round(statistics.median(p for _, p in win), 2)
        sell_exc = b.sell_edge_max - mid
        buy_exc = exact_buy_excursion_bps(b.buy_edge_max, mid)
        abs_dev = abs(b.prem_close - mid)
        half_spread = max(0.0, b.prem_mean - b.sell_edge_mean)
        out.append(
            WarmBar(
                ts=b.ts,
                midline=mid,
                sell_exc=sell_exc,
                buy_exc=buy_exc,
                abs_dev=abs_dev,
                prem_std=b.prem_std,
                half_spread=half_spread,
            )
        )
    return out


def evaluate_band(
    warm: list[WarmBar],
    band_bps: float,
    fee_rt_bps: float,
    slippage_bps: float,
    notional_usd: float = 100.0,
    exit_mode: str = "symmetric",
    half_spread_bps: float = 0.0,
) -> BandEval:
    """Estimate entry opportunities/day and completed round trips/day at candidate band B.

    State machine:
      - FLAT (0): enter SHORT_ENTROPY (+1) if sell_exc >= B, or LONG_ENTROPY (-1) if buy_exc >= B.
        Never claims an intra-bar open+close on the same 1-minute bar.
      - SHORT_ENTROPY (+1): exit to FLAT when buy_exc >= exit_target -> +1 round trip.
      - LONG_ENTROPY (-1): exit to FLAT when sell_exc >= exit_target -> +1 round trip.
    """
    if len(warm) < 2:
        return BandEval(band_bps, 0, 0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0)

    span_sec = max(60.0, float(warm[-1].ts - warm[0].ts))
    days = span_sec / 86400.0

    if exit_mode == "symmetric":
        exit_target = band_bps
        exit_side = band_bps
    elif exit_mode == "midline":
        exit_target = -half_spread_bps
        exit_side = -half_spread_bps
    else:
        raise ValueError(f"unsupported exit_mode: {exit_mode!r}")

    state = 0
    entries = 0
    round_trips = 0
    for bar in warm:
        if state == 0:
            if bar.sell_exc >= band_bps and bar.sell_exc >= bar.buy_exc:
                state = 1
                entries += 1
            elif bar.buy_exc >= band_bps:
                state = -1
                entries += 1
        elif state == 1:
            if bar.buy_exc >= exit_target:
                round_trips += 1
                state = 0
        else:
            if bar.sell_exc >= exit_target:
                round_trips += 1
                state = 0

    opp_per_day = entries / days
    rt_per_day = round_trips / days
    net_rt_bps = band_bps + exit_side - fee_rt_bps - slippage_bps
    exp_net_bps_day = rt_per_day * net_rt_bps
    exp_net_usd_day = exp_net_bps_day * 1e-4 * notional_usd
    return BandEval(
        band_bps=round(band_bps, 4),
        entries=entries,
        round_trips=round_trips,
        opp_per_day=opp_per_day,
        rt_per_day=rt_per_day,
        exit_side_bps=exit_side,
        net_rt_bps=net_rt_bps,
        exp_net_bps_day=exp_net_bps_day,
        exp_net_usd_day=exp_net_usd_day,
    )


def quantile(vals: list[float], q: float) -> float:
    if not vals:
        return 0.0
    s = sorted(vals)
    idx = min(len(s) - 1, max(0, int(round(q * (len(s) - 1)))))
    return s[idx]


def calibrate_symbol(
    symbol: str,
    bars: list[MinuteBar],
    *,
    entropy_fee_bps: float = 0.9,
    hedge_fee_bps: float = 0.0,
    growth_mode: bool | None = None,
    excluded_reason: str | None = None,
    midline_window_h: float = 24.0,
    min_warm_bars: int = 60,
    exit_min_edge_bps: float = 1.0,
    slippage_bps: float = 2.0,
    safety_bps: float = 3.2,
    min_band_floor_bps: float = 6.0,
    noise_k: float = 2.5,
    band_max_cap: float = 30.0,
    band_step: float = 0.5,
    notional_usd: float = 100.0,
    exit_mode: str = "symmetric",
) -> SymbolResult:
    warm = compute_warm_series(bars, midline_window_h=midline_window_h, min_warm_bars=min_warm_bars)
    fee_rt_bps = 2.0 * (entropy_fee_bps + hedge_fee_bps)

    if len(warm) < 2:
        return SymbolResult(
            symbol=symbol,
            status=f"EXCLUDED:{excluded_reason or 'insufficient_data'}",
            growth_mode=growth_mode,
            entropy_fee_bps=entropy_fee_bps,
            hedge_fee_bps=hedge_fee_bps,
            fee_rt_bps=fee_rt_bps,
            warm_minutes=len(warm),
            span_hours=0.0,
            med_dev_bps=0.0,
            intrabar_sigma_bps=0.0,
            sigma_noise_bps=0.0,
            p50_half_spread_bps=0.0,
            p99_exc_bps=0.0,
            band_floor_bps=min_band_floor_bps,
            band_star_bps=None,
            opp_per_day=0.0,
            rt_per_day=0.0,
            net_rt_bps=0.0,
            exp_net_bps_day=0.0,
            exp_net_usd_day=0.0,
            band_k=None,
            band_min_bps=None,
            band_max_bps=None,
            sweep=[],
        )

    span_hours = (warm[-1].ts - warm[0].ts) / 3600.0
    med_dev = statistics.median(b.abs_dev for b in warm)
    intrabar_sigma = statistics.median(b.prem_std for b in warm)
    sigma_noise = max(intrabar_sigma, MAD_TO_SIGMA * med_dev)
    p50_half_spread = statistics.median(b.half_spread for b in warm)
    p99_exc = quantile([max(b.sell_exc, b.buy_exc) for b in warm], 0.99)

    cost_floor = max(min_band_floor_bps, fee_rt_bps + exit_min_edge_bps + safety_bps)
    noise_floor = noise_k * sigma_noise
    band_floor = max(cost_floor, noise_floor)

    start_b = ceil_to_step(band_floor, band_step)
    sweep: list[BandEval] = []
    b = start_b
    while b <= band_max_cap + 1e-9:
        ev = evaluate_band(
            warm,
            b,
            fee_rt_bps=fee_rt_bps,
            slippage_bps=slippage_bps,
            notional_usd=notional_usd,
            exit_mode=exit_mode,
            half_spread_bps=p50_half_spread,
        )
        sweep.append(ev)
        b = round(b + band_step, 6)

    profitable = [ev for ev in sweep if ev.net_rt_bps > 0.0 and ev.round_trips > 0 and ev.exp_net_bps_day > 0.0]
    best: BandEval | None = None
    if profitable:
        # Maximize expected net $/day; tie-break toward higher net/RT (wider, safer band)
        best = max(profitable, key=lambda ev: (round(ev.exp_net_bps_day, 9), ev.net_rt_bps, ev.band_bps))

    status = "CANDIDATE"
    if excluded_reason:
        status = f"EXCLUDED:{excluded_reason}"
    elif growth_mode is False:
        status = "EXCLUDED:no_growth_mode"
    elif best is None:
        status = "EXCLUDED:edge_negative"

    band_star = best.band_bps if best is not None else None
    # band_min_bps is the structural fee+safety floor so the rolling band can narrow when volatility subsides.
    band_min = round(ceil_to_step(cost_floor, band_step), 2)
    band_k: float | None = None
    band_max: float | None = None
    if band_star is not None:
        if med_dev > 1e-6:
            band_k = round(min(20.0, max(0.5, band_star / med_dev)), 2)
        band_max = round(min(40.0, max(band_max_cap, band_star * 2.0, p99_exc)), 1)
        band_max = max(band_max, band_star, band_min)

    return SymbolResult(
        symbol=symbol,
        status=status,
        growth_mode=growth_mode,
        entropy_fee_bps=entropy_fee_bps,
        hedge_fee_bps=hedge_fee_bps,
        fee_rt_bps=fee_rt_bps,
        warm_minutes=len(warm),
        span_hours=span_hours,
        med_dev_bps=med_dev,
        intrabar_sigma_bps=intrabar_sigma,
        sigma_noise_bps=sigma_noise,
        p50_half_spread_bps=p50_half_spread,
        p99_exc_bps=p99_exc,
        band_floor_bps=band_floor,
        band_star_bps=band_star,
        opp_per_day=best.opp_per_day if best else 0.0,
        rt_per_day=best.rt_per_day if best else 0.0,
        net_rt_bps=best.net_rt_bps if best else 0.0,
        exp_net_bps_day=best.exp_net_bps_day if best else 0.0,
        exp_net_usd_day=best.exp_net_usd_day if best else 0.0,
        band_k=band_k,
        band_min_bps=band_min if band_star is not None else None,
        band_max_bps=band_max,
        sweep=sweep,
    )


def rank_and_select(results: list[SymbolResult], top_n: int = 20) -> list[SymbolResult]:
    eligible = [r for r in results if not r.status.startswith("EXCLUDED:")]
    excluded = [r for r in results if r.status.startswith("EXCLUDED:")]
    eligible.sort(key=lambda r: (-r.exp_net_bps_day, -r.net_rt_bps, r.symbol))
    excluded.sort(key=lambda r: r.symbol)
    for idx, r in enumerate(eligible):
        r.status = "SELECTED" if idx < top_n else "BELOW_CUTOFF"
    return eligible + excluded


def fetch_growth_modes(dex: str = "xyz", info_url: str = HL_INFO_URL, timeout: float = 10.0) -> dict[str, bool]:
    payload = json.dumps({"type": "meta", "dex": dex}).encode("utf-8")
    req = urllib.request.Request(
        info_url,
        data=payload,
        headers={"Content-Type": "application/json", "User-Agent": "entropy-arb-rs-calibrate/1.0"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    modes: dict[str, bool] = {}
    for asset in data.get("universe", []):
        name = str(asset.get("name", ""))
        sym = name.split(":", 1)[-1] if ":" in name else name
        if sym:
            modes[sym] = asset.get("growthMode") == "enabled"
    return modes


def parse_fee_overrides(spec: str | None) -> dict[str, float]:
    """Parse `--fees` as either `SYM=1.5,OTHER=9.0` or a JSON file mapping symbol -> fee_bps."""
    if not spec:
        return {}
    p = Path(spec)
    if p.is_file():
        raw = json.loads(p.read_text(encoding="utf-8"))
        return {str(k).upper(): float(v) for k, v in raw.items()}
    out: dict[str, float] = {}
    for part in spec.split(","):
        part = part.strip()
        if not part:
            continue
        sep = "=" if "=" in part else ":"
        if sep not in part:
            raise ValueError(f"invalid --fees entry {part!r}; expected SYM=bps or JSON path")
        sym, val = part.split(sep, 1)
        out[sym.strip().upper()] = float(val.strip())
    return out


def render_yaml_snippet(
    r: SymbolResult,
    *,
    midline_window_h: float,
    band_window_h: float,
    exit_min_edge_bps: float,
    dex: str,
) -> str:
    assert r.band_star_bps is not None and r.band_min_bps is not None and r.band_max_bps is not None
    lines = [
        f"# Auto-calibrated thresholds snippet for {r.symbol} (do NOT commit to public repo)",
        f"# Calibrated from {r.warm_minutes} warm 1m bars ({r.span_hours:.1f} h); "
        f"fee_rt={r.fee_rt_bps:.2f} bps (dex={dex}, growthMode={r.growth_mode})",
        f"# Expected: {r.opp_per_day:.1f} entries/d, {r.rt_per_day:.1f} RT/d, "
        f"net {r.net_rt_bps:.2f} bps/RT -> {r.exp_net_bps_day:.1f} bps/d (${r.exp_net_usd_day:.2f}/d per $100)",
        "thresholds:",
        f"  upper_bps: {r.band_star_bps:.2f}",
        f"  lower_bps: {r.band_star_bps:.2f}",
        f"  midline_window_h: {midline_window_h:g}",
        f"  exit_min_edge_bps: {exit_min_edge_bps:g}",
    ]
    if r.band_k is not None:
        lines.extend(
            [
                f"  band_k: {r.band_k:.2f}",
                f"  band_window_h: {band_window_h:g}",
                f"  band_min_bps: {r.band_min_bps:.2f}",
                f"  band_max_bps: {r.band_max_bps:.2f}",
            ]
        )
    return "\n".join(lines) + "\n"


def render_report_md(results: list[SymbolResult], args: argparse.Namespace) -> str:
    selected = [r for r in results if r.status == "SELECTED"]
    excluded = [r for r in results if r.status.startswith("EXCLUDED:")]
    below = [r for r in results if r.status == "BELOW_CUTOFF"]

    lines = [
        "# Two-Leg Band Calibration Report",
        "",
        "## Parameters",
        f"- minutes dir: `{args.minutes}`",
        f"- dex: `{args.dex}` (check-growth: `{args.check_growth}`)",
        f"- default fees: entropy `{args.entropy_fee_bps}` bps/leg (non-growth `{args.non_growth_fee_bps}`), hedge `{args.hedge_fee_bps}` bps/leg",
        f"- midline window: `{args.midline_window_h}h`, band window: `{args.band_window_h}h`",
        f"- exit mode: `{args.exit_mode}`, exit_min_edge: `{args.exit_min_edge_bps}` bps, slippage buffer: `{args.slippage_bps}` bps, safety: `{args.safety_bps}` bps, floor: `>= {args.min_band_floor_bps}` bps, noise_k: `{args.noise_k}`",
        f"- notional reference: `${args.notional_usd:g}` per round trip; top-N: `{args.top_n}`",
        "",
        "## Aggregate Summary",
        f"- Total symbols evaluated: **{len(results)}**",
        f"- Selected (top {args.top_n}): **{len(selected)}**",
        f"- Below cutoff: **{len(below)}**",
        f"- Excluded: **{len(excluded)}**",
    ]
    if selected:
        bands = [r.band_star_bps for r in selected if r.band_star_bps is not None]
        tot_rt = sum(r.rt_per_day for r in selected)
        tot_bps = sum(r.exp_net_bps_day for r in selected)
        tot_usd = sum(r.exp_net_usd_day for r in selected)
        lines.extend(
            [
                f"- Selected B* range: **{min(bands):.1f}–{max(bands):.1f} bps** (median **{statistics.median(bands):.1f} bps**)",
                f"- Selected total est. round trips/day: **{tot_rt:.1f}** (median **{statistics.median(r.rt_per_day for r in selected):.1f}**/sym)",
                f"- Selected total est. net bps/day: **{tot_bps:.1f}** (${tot_usd:.2f}/day per ${args.notional_usd:g} notional/sym)",
            ]
        )

    lines.extend(
        [
            "",
            "## Per-Symbol Results (Ranked)",
            "",
            "| Rank | Symbol | Status | Growth | Fee RT | med\\|dev\\| | σ_noise | Floor | B* | Opp/d | RT/d | Net/RT | Net bps/d | Net $/d | band_k | band_min | band_max |",
            "|---:|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
        ]
    )
    for idx, r in enumerate(results, start=1):
        gm = "yes" if r.growth_mode is True else ("no" if r.growth_mode is False else "-")
        bstar = f"{r.band_star_bps:.1f}" if r.band_star_bps is not None else "-"
        bk = f"{r.band_k:.2f}" if r.band_k is not None else "-"
        bmin = f"{r.band_min_bps:.1f}" if r.band_min_bps is not None else "-"
        bmax = f"{r.band_max_bps:.1f}" if r.band_max_bps is not None else "-"
        lines.append(
            f"| {idx} | {r.symbol} | {r.status} | {gm} | {r.fee_rt_bps:.2f} | {r.med_dev_bps:.2f} | "
            f"{r.sigma_noise_bps:.2f} | {r.band_floor_bps:.1f} | {bstar} | {r.opp_per_day:.1f} | "
            f"{r.rt_per_day:.1f} | {r.net_rt_bps:.1f} | {r.exp_net_bps_day:.1f} | {r.exp_net_usd_day:.2f} | "
            f"{bk} | {bmin} | {bmax} |"
        )
    lines.append("")
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Calibrate per-symbol two-leg bands from minutes-L-*.csv data.")
    p.add_argument("--minutes", default="data/n100-minutes", help="Directory containing minutes-L-<SYM>.csv files")
    p.add_argument("--out", default="calib", help="Output directory for report and YAML snippets (git-excluded)")
    p.add_argument("--dex", default="xyz", help="Hyperliquid builder dex name for --check-growth")
    p.add_argument("--check-growth", action="store_true", help="Query HL /info meta (read-only) for growthMode")
    p.add_argument("--exclude", default="", help="Comma-separated list of symbols to hard-exclude")
    p.add_argument("--fees", default=None, help="Per-symbol entropy fee overrides: SYM=bps,... or JSON path")
    p.add_argument("--entropy-fee-bps", type=float, default=0.9, help="Default Entropy per-leg taker fee (growth mode)")
    p.add_argument("--non-growth-fee-bps", type=float, default=9.0, help="Entropy per-leg taker fee without growthMode")
    p.add_argument("--hedge-fee-bps", type=float, default=0.0, help="Default Hedge/Lighter per-leg taker fee")
    p.add_argument("--midline-window-h", type=float, default=24.0, help="Rolling median midline window (hours)")
    p.add_argument("--band-window-h", type=float, default=24.0, help="Rolling band window (hours) written to snippets")
    p.add_argument("--exit-mode", choices=("symmetric", "midline"), default="symmetric", help="Round-trip exit model")
    p.add_argument("--exit-min-edge-bps", type=float, default=1.0, help="Minimum exit edge (bps)")
    p.add_argument("--slippage-bps", type=float, default=2.0, help="Round-trip slippage buffer (bps)")
    p.add_argument("--safety-bps", type=float, default=3.2, help="Safety margin above fees + exit_min_edge (bps)")
    p.add_argument("--min-band-floor-bps", type=float, default=6.0, help="Hard floor on candidate band B (bps)")
    p.add_argument("--noise-k", type=float, default=2.5, help="Noise multiplier k for B >= k * sigma_noise")
    p.add_argument("--band-max-cap", type=float, default=30.0, help="Upper bound of candidate band search (bps)")
    p.add_argument("--band-step", type=float, default=0.5, help="Candidate band search grid step (bps)")
    p.add_argument("--notional-usd", type=float, default=100.0, help="Reference order notional ($) for $/day")
    p.add_argument("--top-n", type=int, default=20, help="Number of top symbols to select")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    files = sorted(glob.glob(os.path.join(args.minutes, "minutes-L-*.csv")))
    if not files:
        print(f"error: no minutes-L-*.csv files found under {args.minutes}", file=sys.stderr)
        return 2

    manual_exclude = {s.strip().upper() for s in args.exclude.split(",") if s.strip()}
    fee_overrides = parse_fee_overrides(args.fees)

    growth_modes: dict[str, bool] = {}
    if args.check_growth:
        try:
            growth_modes = fetch_growth_modes(dex=args.dex)
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
            print(f"error: failed to fetch HL meta growthMode for dex={args.dex}: {exc}", file=sys.stderr)
            return 1

    results: list[SymbolResult] = []
    for path in files:
        base = os.path.basename(path)
        sym = base[len("minutes-L-") : -len(".csv")].upper()
        gm: bool | None = growth_modes.get(sym) if args.check_growth else None
        if sym in fee_overrides:
            ent_fee = fee_overrides[sym]
        elif gm is False:
            ent_fee = args.non_growth_fee_bps
        else:
            ent_fee = args.entropy_fee_bps
        excl = "manual" if sym in manual_exclude else None
        bars = parse_minutes_csv(path)
        res = calibrate_symbol(
            sym,
            bars,
            entropy_fee_bps=ent_fee,
            hedge_fee_bps=args.hedge_fee_bps,
            growth_mode=gm,
            excluded_reason=excl,
            midline_window_h=args.midline_window_h,
            exit_min_edge_bps=args.exit_min_edge_bps,
            slippage_bps=args.slippage_bps,
            safety_bps=args.safety_bps,
            min_band_floor_bps=args.min_band_floor_bps,
            noise_k=args.noise_k,
            band_max_cap=args.band_max_cap,
            band_step=args.band_step,
            notional_usd=args.notional_usd,
            exit_mode=args.exit_mode,
        )
        results.append(res)

    ranked = rank_and_select(results, top_n=args.top_n)

    out_dir = Path(args.out)
    snippets_dir = out_dir / "snippets"
    snippets_dir.mkdir(parents=True, exist_ok=True)

    report_md = render_report_md(ranked, args)
    (out_dir / "report.md").write_text(report_md, encoding="utf-8")

    (out_dir / "report.json").write_text(
        json.dumps([asdict(r) for r in ranked], indent=2) + "\n",
        encoding="utf-8",
    )

    with open(out_dir / "sweep.csv", "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["symbol", "status", "band_bps", "entries", "round_trips", "opp_per_day", "rt_per_day", "net_rt_bps", "exp_net_bps_day", "exp_net_usd_day"])
        for r in ranked:
            for ev in r.sweep:
                w.writerow([
                    r.symbol,
                    r.status,
                    f"{ev.band_bps:.2f}",
                    ev.entries,
                    ev.round_trips,
                    f"{ev.opp_per_day:.3f}",
                    f"{ev.rt_per_day:.3f}",
                    f"{ev.net_rt_bps:.3f}",
                    f"{ev.exp_net_bps_day:.3f}",
                    f"{ev.exp_net_usd_day:.4f}",
                ])

    selected = [r for r in ranked if r.status == "SELECTED"]
    (out_dir / "top20.txt").write_text("\n".join(r.symbol for r in selected) + "\n", encoding="utf-8")

    # Clean stale snippets from previous runs
    for old in snippets_dir.glob("thresholds-*.yaml"):
        old.unlink()
    for r in selected:
        snippet = render_yaml_snippet(
            r,
            midline_window_h=args.midline_window_h,
            band_window_h=args.band_window_h,
            exit_min_edge_bps=args.exit_min_edge_bps,
            dex=args.dex,
        )
        (snippets_dir / f"thresholds-{r.symbol}.yaml").write_text(snippet, encoding="utf-8")

    print(f"Calibrated {len(ranked)} symbols -> {len(selected)} selected; wrote report and snippets to {out_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
