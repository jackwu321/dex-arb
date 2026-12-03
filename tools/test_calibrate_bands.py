#!/usr/bin/env python3
"""Unit tests for tools/calibrate_bands.py (minute conservative/optimistic + tick BBO modes)."""

from __future__ import annotations

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import calibrate_bands as cb  # noqa: E402


def make_oscillating_bars(
    n_bars: int,
    *,
    midline: float = 0.0,
    amp_bps: float = 10.0,
    mean_offset_bps: float = 8.0,
    prem_std: float = 1.0,
    half_spread: float = 1.0,
    start_ts: int = 1_700_000_000,
) -> list[cb.MinuteBar]:
    """Synthetic 1-minute bars alternating +amp / -amp around midline.

    `mean_offset_bps` sets the 1-minute mean executable edge (so `mean + cons_z * std` controls
    whether the conservative estimator accepts the bar).
    """
    bars: list[cb.MinuteBar] = []
    for i in range(n_bars):
        ts = start_ts + 60 * i
        if i % 2 == 0:
            sell_max = midline + amp_bps
            sell_mean = midline + mean_offset_bps
            buy_max = -midline - 2.0
            buy_mean = -midline - 2.0
            close = midline + amp_bps * 0.2
        else:
            sell_max = midline - 2.0
            sell_mean = midline - 2.0
            x_max = (midline - amp_bps) / 1e4
            buy_max = (1.0 / (1.0 + x_max) - 1.0) * 1e4
            x_mean = (midline - mean_offset_bps) / 1e4
            buy_mean = (1.0 / (1.0 + x_mean) - 1.0) * 1e4
            close = midline - amp_bps * 0.2
        bars.append(
            cb.MinuteBar(
                ts=ts,
                prem_mean=midline,
                prem_close=close,
                prem_std=prem_std,
                sell_edge_mean=sell_mean - half_spread * 0.0,
                sell_edge_max=sell_max,
                buy_edge_mean=buy_mean,
                buy_edge_max=buy_max,
                samples=60,
            )
        )
    return bars


def make_tick(ts: float, e_mid: float, h_mid: float, half_spread_bps: float = 0.5) -> cb.BboTick:
    hs = half_spread_bps * 1e-4
    return cb.BboTick(
        ts=ts,
        e_bid=e_mid * (1.0 - hs),
        e_bid_sz=10.0,
        e_ask=e_mid * (1.0 + hs),
        e_ask_sz=10.0,
        h_bid=h_mid * (1.0 - hs),
        h_bid_sz=10.0,
        h_ask=h_mid * (1.0 + hs),
        h_ask_sz=10.0,
    )


class CalibrateBandsMathTests(unittest.TestCase):
    def test_exact_buy_excursion_matches_engine_reciprocal(self) -> None:
        for mid in (-25.0, 0.0, 40.0):
            for band in (6.0, 12.5, 25.0):
                x = (mid - band) / 1e4
                hurdle = (1.0 / (1.0 + x) - 1.0) * 1e4
                exc = cb.exact_buy_excursion_bps(hurdle, mid)
                self.assertAlmostEqual(exc, band, places=9)

    def test_ceil_to_step_never_rounds_below_floor(self) -> None:
        self.assertEqual(cb.ceil_to_step(6.0, 0.5), 6.0)
        self.assertEqual(cb.ceil_to_step(6.01, 0.5), 6.5)
        self.assertEqual(cb.ceil_to_step(22.2, 0.5), 22.5)

    def test_minute_conservative_rejects_fleeting_single_sample_spikes(self) -> None:
        # Peak touches +10/-10 bps, but mean is -1 bps with std 0.5 -> mean + 2.5*std = +0.25 bps.
        # Optimistic sees 70 RTs; conservative sees 0 RTs and marks symbol edge_negative!
        bars = make_oscillating_bars(200, amp_bps=10.0, mean_offset_bps=-1.0, prem_std=0.5)
        res = cb.calibrate_symbol("SPIKY", bars, growth_mode=True)
        self.assertEqual(res.status, "EXCLUDED:edge_negative")
        self.assertIsNone(res.band_star_bps)
        self.assertEqual(res.rt_per_day, 0.0)
        self.assertGreater(res.opt_rt_per_day, 0.0)
        self.assertIsNotNone(res.opt_band_star_bps)

    def test_minute_conservative_haircut_and_ranking(self) -> None:
        # Sustained oscillations (mean_offset=9.0, std=1.0 -> mean+2.5*std >= 10) pass conservative.
        bars_hi = make_oscillating_bars(300, amp_bps=12.0, mean_offset_bps=10.5, prem_std=1.0)
        bars_lo = make_oscillating_bars(300, amp_bps=7.0, mean_offset_bps=6.0, prem_std=0.8)
        r_hi = cb.calibrate_symbol("HI", bars_hi, growth_mode=True, cons_hedge_haircut_bps=1.5)
        r_lo = cb.calibrate_symbol("LO", bars_lo, growth_mode=True, cons_hedge_haircut_bps=1.5)
        r_ng = cb.calibrate_symbol("MSTR", bars_hi, entropy_fee_bps=9.0, growth_mode=False)
        # Conservative net_rt_bps is 3.0 bps lower than optimistic at the same band
        self.assertLess(r_hi.net_rt_bps, r_hi.opt_net_rt_bps)
        self.assertAlmostEqual(r_hi.opt_net_rt_bps - r_hi.net_rt_bps, 3.0, places=6)
        ranked = cb.rank_and_select([r_lo, r_ng, r_hi], top_n=1)
        self.assertEqual([r.symbol for r in ranked], ["HI", "LO", "MSTR"])
        self.assertEqual([r.status for r in ranked], ["SELECTED", "BELOW_CUTOFF", "EXCLUDED:no_growth_mode"])

    def test_tick_mode_enforces_persist_sec(self) -> None:
        # 1-minute warm-up at parity (min_warm_bars=1) then a fleeting 0.1s spike at +12 bps
        ticks: list[cb.BboTick] = [make_tick(0.0, 100.0, 100.0), make_tick(30.0, 100.0, 100.0)]
        # Minute 1 starts at t=60.0 -> midline = 0.0
        # Fleeting +12 bps spike lasting only 0.10 s (< persist_sec=0.30 s)
        ticks.append(make_tick(60.0, 100.12, 100.0, half_spread_bps=0.2))
        ticks.append(make_tick(60.10, 100.12, 100.0, half_spread_bps=0.2))
        ticks.append(make_tick(60.20, 100.0, 100.0, half_spread_bps=0.2))
        # Fleeting -12 bps spike lasting 0.10 s
        ticks.append(make_tick(61.0, 99.88, 100.0, half_spread_bps=0.2))
        ticks.append(make_tick(61.10, 99.88, 100.0, half_spread_bps=0.2))
        ticks.append(make_tick(61.20, 100.0, 100.0, half_spread_bps=0.2))
        ticks.append(make_tick(62.0, 100.0, 100.0, half_spread_bps=0.2))

        warm, *_ = cb.compute_tick_midlines(ticks, min_warm_bars=1)
        ev = cb.evaluate_band_ticks(warm, band_bps=8.0, fee_rt_bps=1.8, slippage_bps=2.0, persist_sec=0.3, hedge_latency_ms=350.0)
        self.assertEqual(ev.entries, 0)
        self.assertEqual(ev.round_trips, 0)

    def test_tick_mode_settles_hedge_at_t_plus_latency(self) -> None:
        # Warm-up minute 0 at parity -> midline = 0
        ticks: list[cb.BboTick] = [make_tick(0.0, 100.0, 100.0), make_tick(30.0, 100.0, 100.0)]
        # Sustained +12 bps sell-entropy excursion from t=60.0 to t=60.4 (persists 0.4s >= 0.3s)
        # Entropy bid ~ 100.12, Lighter ask = 100.00 at trigger t=60.4
        ticks.append(make_tick(60.0, 100.12, 100.0, half_spread_bps=0.0))
        ticks.append(make_tick(60.4, 100.12, 100.0, half_spread_bps=0.0))
        # At t=60.75 (t + 350ms): Lighter catches up by +6 bps -> h_ask = 100.06!
        # So realized entry edge = (100.12 / 100.06 - 1)*1e4 ~= +6.0 bps (NOT +12 bps!)
        ticks.append(make_tick(60.75, 100.12, 100.06, half_spread_bps=0.0))
        # Sustained -12 bps buy-entropy exit from t=62.0 to t=62.4 (e_ask=99.88, h_bid=100.00)
        ticks.append(make_tick(62.0, 99.88, 100.0, half_spread_bps=0.0))
        ticks.append(make_tick(62.4, 99.88, 100.0, half_spread_bps=0.0))
        # At t=62.75 (t + 350ms): Lighter moves adversely by -6 bps -> h_bid = 99.94!
        # Realized exit edge = (99.94 / 99.88 - 1)*1e4 ~= +6.0 bps
        ticks.append(make_tick(62.75, 99.88, 99.94, half_spread_bps=0.0))

        warm, *_ = cb.compute_tick_midlines(ticks, min_warm_bars=1)
        # With 0ms latency: realized gross ~= 12 + 12 = 24 bps -> net = 24 - 1.8 - 2.0 = 20.2 bps
        ev_zero = cb.evaluate_band_ticks(warm, band_bps=10.0, fee_rt_bps=1.8, slippage_bps=2.0, persist_sec=0.3, hedge_latency_ms=0.0)
        # With 350ms latency: realized gross ~= 6 + 6 = 12 bps -> net = 12 - 1.8 - 2.0 = 8.2 bps
        ev_lat = cb.evaluate_band_ticks(warm, band_bps=10.0, fee_rt_bps=1.8, slippage_bps=2.0, persist_sec=0.3, hedge_latency_ms=350.0)

        self.assertEqual(ev_zero.round_trips, 1)
        self.assertEqual(ev_lat.round_trips, 1)
        self.assertAlmostEqual(ev_zero.net_rt_bps, 20.214, places=1)
        self.assertAlmostEqual(ev_lat.net_rt_bps, 8.204, places=1)
        self.assertLess(ev_lat.net_rt_bps, ev_zero.net_rt_bps - 10.0)


if __name__ == "__main__":
    unittest.main()
