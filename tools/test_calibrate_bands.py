#!/usr/bin/env python3
"""Unit tests for tools/calibrate_bands.py core calibration math."""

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
    prem_std: float = 0.5,
    half_spread: float = 1.0,
    start_ts: int = 1_700_000_000,
) -> list[cb.MinuteBar]:
    """Synthetic 1-minute bars alternating +amp / -amp around midline."""
    bars: list[cb.MinuteBar] = []
    for i in range(n_bars):
        ts = start_ts + 60 * i
        if i % 2 == 0:
            sell_max = midline + amp_bps
            buy_max = -midline - 2.0
            close = midline + amp_bps * 0.2
        else:
            sell_max = midline - 2.0
            # Exact buy_edge that produces excursion `amp_bps` below `midline`:
            x = (midline - amp_bps) / 1e4
            buy_max = (1.0 / (1.0 + x) - 1.0) * 1e4
            close = midline - amp_bps * 0.2
        bars.append(
            cb.MinuteBar(
                ts=ts,
                prem_mean=midline,
                prem_close=close,
                prem_std=prem_std,
                sell_edge_mean=midline - half_spread,
                sell_edge_max=sell_max,
                buy_edge_mean=-midline - half_spread,
                buy_edge_max=buy_max,
                samples=60,
            )
        )
    return bars


class CalibrateBandsMathTests(unittest.TestCase):
    def test_exact_buy_excursion_matches_engine_reciprocal(self) -> None:
        # Engine hurdle: buy_edge >= (1/(1 + (mid - B)/1e4) - 1) * 1e4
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

    def test_warm_series_skips_cold_window_and_tracks_rolling_median(self) -> None:
        bars = make_oscillating_bars(100, midline=5.0, amp_bps=9.0)
        warm = cb.compute_warm_series(bars, midline_window_h=24.0, min_warm_bars=60)
        # First 59 bars are cold, bars 60..100 (41 bars) are warm
        self.assertEqual(len(warm), 41)
        for wb in warm:
            self.assertAlmostEqual(wb.midline, 5.0, places=2)
            self.assertTrue(abs(wb.sell_exc - 9.0) < 1e-6 or abs(wb.buy_exc - 9.0) < 1e-6)

    def test_evaluate_band_round_trips_and_one_sided_penalty(self) -> None:
        # 200 alternating bars at +-10 bps -> after 59 cold bars, 141 warm bars -> ~70 RTs
        bars = make_oscillating_bars(200, midline=0.0, amp_bps=10.0)
        warm = cb.compute_warm_series(bars, midline_window_h=24.0, min_warm_bars=60)
        ev = cb.evaluate_band(warm, band_bps=10.0, fee_rt_bps=1.8, slippage_bps=2.0)
        self.assertGreaterEqual(ev.entries, ev.round_trips)
        self.assertEqual(ev.round_trips, 70)
        self.assertAlmostEqual(ev.net_rt_bps, 20.0 - 1.8 - 2.0, places=9)

        # Above amplitude -> zero opportunities
        ev_hi = cb.evaluate_band(warm, band_bps=10.5, fee_rt_bps=1.8, slippage_bps=2.0)
        self.assertEqual(ev_hi.entries, 0)
        self.assertEqual(ev_hi.round_trips, 0)

        # Pure one-sided excursion (sell only, never reverts to buy side) -> 1 entry, 0 completed RTs
        one_sided = [
            cb.WarmBar(ts=1000 + 60 * i, midline=0.0, sell_exc=12.0, buy_exc=-5.0, abs_dev=1.0, prem_std=0.5, half_spread=1.0)
            for i in range(100)
        ]
        ev_one = cb.evaluate_band(one_sided, band_bps=8.0, fee_rt_bps=1.8, slippage_bps=2.0)
        self.assertEqual(ev_one.entries, 1)
        self.assertEqual(ev_one.round_trips, 0)
        self.assertEqual(ev_one.exp_net_bps_day, 0.0)

    def test_calibrate_symbol_respects_floor_noise_and_growth_exclusion(self) -> None:
        bars = make_oscillating_bars(300, midline=0.0, amp_bps=10.0, prem_std=0.5)
        res = cb.calibrate_symbol("TEST", bars, entropy_fee_bps=0.9, hedge_fee_bps=0.0, growth_mode=True)
        self.assertEqual(res.status, "CANDIDATE")
        self.assertEqual(res.band_star_bps, 10.0)
        self.assertGreaterEqual(res.band_star_bps, res.band_floor_bps)
        self.assertGreater(res.exp_net_bps_day, 0.0)
        self.assertIsNotNone(res.band_k)
        self.assertLessEqual(res.band_min_bps, res.band_star_bps)
        self.assertGreaterEqual(res.band_max_bps, res.band_star_bps)

        # High intrabar noise raises floor above 6 bps
        noisy_bars = make_oscillating_bars(300, midline=0.0, amp_bps=12.0, prem_std=4.0)
        res_noisy = cb.calibrate_symbol("NOISY", noisy_bars, noise_k=2.5, growth_mode=True)
        self.assertAlmostEqual(res_noisy.band_floor_bps, 10.0, places=6)
        self.assertGreaterEqual(res_noisy.band_star_bps, 10.0)

        # Non-growth mode hard-excluded
        res_ng = cb.calibrate_symbol("MSTR", bars, entropy_fee_bps=9.0, growth_mode=False)
        self.assertEqual(res_ng.status, "EXCLUDED:no_growth_mode")

    def test_rank_and_select_top_n(self) -> None:
        bars_hi = make_oscillating_bars(300, amp_bps=12.0)
        bars_lo = make_oscillating_bars(300, amp_bps=7.0)
        r1 = cb.calibrate_symbol("HI", bars_hi, growth_mode=True)
        r2 = cb.calibrate_symbol("LO", bars_lo, growth_mode=True)
        r3 = cb.calibrate_symbol("NG", bars_hi, entropy_fee_bps=9.0, growth_mode=False)
        ranked = cb.rank_and_select([r2, r3, r1], top_n=1)
        self.assertEqual([r.symbol for r in ranked], ["HI", "LO", "NG"])
        self.assertEqual([r.status for r in ranked], ["SELECTED", "BELOW_CUTOFF", "EXCLUDED:no_growth_mode"])


if __name__ == "__main__":
    unittest.main()
