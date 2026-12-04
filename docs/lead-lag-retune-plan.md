# Lead-lag retune plan (2026-12-04)

Owner: claude (plan + review). Implementer: agy. Branch: `feat/ll-retune` (from `main` @ 6b0a625).

## Why: what the Tokyo half-day shadow showed

13 h of Tokyo shadow (20 symbols, 2026-12-03 14:19 → 12-04 03:22 UTC) produced **0 lead-lag entries**:

1. **LLR is not the bottleneck.** Lighter leads XYZ clearly: `llr_he` is above 1.30 almost all the time on 19 of 20 symbols. `min_llr` / `min_lead_corr` stay unchanged.
2. **The empirical gate (`direction_ok`) is the bottleneck.** About 90 % of skips are `no_leader`. In ~80 % of status samples the empirical beta is below 0.20 and/or the hit rate is below 0.25. Cross-symbol medians are beta ≈ 0.1 and hit ≈ 0.2. Note: `no_leader` is checked before the impulse gate, so skip counts reflect time spent without a leader, not missed impulses.
3. **The candidates that passed every gate were blocked by the shadow risk gate.** 96 `risk gate blocked entry on XYZ: XYZ free $2` lines on ANT/DRAM/NVDA/SNDK/SOXL. The shadow forwards `fetch_margin` to the dummy address 0x…01, which holds about $2. This is fixed separately on `feat/shadow-virtual-equity` (claude). It is a prerequisite for any lead-lag sim result.

### Root cause of the low beta/hit: execution latency is double-counted in exchange time

Estimator samples are aligned on **exchange time** (`sample.ts = ex_ts`). Probes measure the realistic entry at `t0 + exec_latency_sec`, where `t0` is the leader's exchange time. Today:

```
exec_latency_sec(follower) = follower feed-age p50 + order_latency(follower)
                           ≈ XYZ 280 ms + 150 ms ≈ 430 ms
```

That is the right number for the **simulator**, which looks up the book in *local* time (`--sim-feed-comp`). It is wrong in exchange time. Our IOC reaches the XYZ matching engine at about:

```
t0 + leader feed age (we only see the impulse once Lighter's frame arrives, ~3 ms)
   + signal_persist_sec (0.10 s confirmation)
   + order_latency(follower) (150 ms)
   ≈ 255 ms
```

The follower's own feed age only makes our *view* of the follower stale. That staleness is already captured, because `follow0` / `follow_entry` are read on the follower's exchange timeline. So the estimator measures beta and hit about 175 ms too late (430 vs 255 ms after t0). It also skips `latency_too_high` whenever the catch-up lag τ is between 255 and 430 ms, and it discounts the prior beta by the wrong remaining fraction. For a lag that typically completes within ~0.5 s, this is the single largest bias against entries.

### Second bias: the probe population is weaker than the entry population

Probes register at `disloc ≥ 0.5 × min_disloc_bps` with no z-score gate. Entries require `disloc ≥ min_disloc_bps` and `z ≥ min_impulse_zscore`. The median beta from weak, noisy probes is applied to strong entry candidates, which understates follow-through.

## Design principle for the thresholds

- **Direction gate** (`min_llr`, `min_lead_corr`, `min_follow_beta`, `min_hit_rate`) answers one question: *is there a lead-lag relation right now?* It should be loose.
- **Per-trade gate** (`expected_remaining_move = eff_beta × disloc ≥ spread + 2·fee + latency buffer + min_net_edge`, then the L2 plan) answers a different one: *is this specific dislocation profitable?* It already enforces the economics.

With today's numbers a trade needs `eff_beta × disloc ≳ 5.8 bps`. A beta of 0.10 therefore needs a dislocation ≥ 58 bps, which keeps the per-trade gate strict even when the direction gate is loose. The tight direction gate (0.20 / 0.25) mainly suppresses the *rare large dislocations*, which are exactly the profitable ones.

## Milestones (agy implements, claude reviews)

### M1 — exchange-time execution latency (code)

- `estimator.rs`: split latency into two methods.
  - `exec_latency_sec(leader, cfg)` = leader feed-age p50 (prior until `min_feed_age_samples`) + `cfg.signal_persist_sec` + `cfg.order_latency_sec(follower)`. Use this for probe `t_entry`, `effective_beta`, and the engine's `latency_too_high` / `edge_gone_after_latency` gates.
  - Keep the old `follower feed age + order latency` number only as a diagnostic, e.g. `view_latency_sec`, for status/logging. **Do not change the simulator** (`--sim-feed-comp` stays as is).
- Update doc comments and the `Probe.exec_latency_sec` comment.
- `engine.rs` status line: show the new exec latency, e.g. `exec 255ms`.
- Tests (`tests/k_lead_lag_unit.rs`):
  - (a) Hedge leads with entropy feed age 300 ms, hedge feed age 3 ms, persist 0.1 s, entropy order latency 150 ms → exec ≈ 0.253 s.
  - (b) A probe's `follow_entry` is taken at `t0 + that latency`.
  - (c) With τ = 0.35 s, `latency_too_high` no longer fires, but it still fires at τ = 0.2 s.

### M2 — align the probe population with the entry gates (code)

- `register_probe`: require `disloc ≥ cfg.min_disloc_bps` (was 0.5×). When `cfg.min_impulse_zscore > 0`, also require `|mv| / max(vol_leader, vol_floor_bps) ≥ min_impulse_zscore`, using the same background vol the entry gate uses (`stats.vol_*_bps`).
- Test: a probe below either gate is not registered.

### M3 — per-event CSV for offline calibration (code)

- On every settled probe, append one row to `<log-dir>/ll-events-<SYM>.csv`:
  `t0_ex, leader, dir, impulse_bps, zscore, disloc_bps, follower_spread_bps, cost_bps, exec_latency_ms, tau_ms (empty if none), raw_at_entry_bps, post_lat_bps, beta, hit`.
  - `raw_at_entry_bps` = the follower move from `follow0` to `follow_entry`.
  - `post_lat_bps` = the move from `follow_entry` to the horizon.
- Write it the same way as `ll_trades_csv` (header once, append). Path wiring goes next to `paths.ll_trades_csv`. Shadow-safe: only under `--log-dir`.
- Test: one settled probe produces one well-formed row.
- Why: the recorded `bbo-*.csv` is 1 Hz, which is useless for a 250 ms lag. This CSV makes the next retune data-driven, e.g. conditional beta by dislocation bucket.

### M4 — thresholds and sizing (config)

`config-lead-lag.example.yaml` gets generic, documented defaults. The Tokyo bundle gets the same values:

| Key | Was (Tokyo) | New | Reason |
|---|---|---|---|
| `min_llr` | 1.30 | 1.30 | not binding |
| `min_lead_corr` | 0.15 | 0.15 | not binding |
| `min_follow_beta` | 0.20 | **0.10** | direction gate = existence; economics enforced per trade |
| `min_hit_rate` | 0.25 | **0.15** | same; hit = post-latency move > *full round-trip cost*, a strict definition |
| `min_net_edge_bps` | 2.0 | **1.0** | required move ≈ 5.8 → 4.8 bps; the latency buffer (1 bp) stays |
| `min_impulse_bps` / `min_disloc_bps` / `min_impulse_zscore` | 5 / 4 / 1.5 | unchanged | looser signals cannot clear `beta × disloc ≥ cost` anyway |
| `execution.leverage`, hard-limit `max_leverage` | 3 | **5** | user: lift leverage because opportunity is scarce |
| `max_position_usd` | 150 | **250** | 1000 USDC × 5 ÷ 20 symbols |
| `max_order_notional_usd` | 100 | **150** | ~0.6 of the cap per order; still `take_fraction` 0.5 of profitable depth |

Leverage rationale: entries are rare and only one follower position is open per symbol. Isolated margin needed is 250 / 5 = 50 USDC per symbol, or 1000 USDC across 20 symbols. That is the same budget, with per-trade PnL ×1.67. `daily_loss_stop_usd` stays at 50 per symbol, and `adverse_stop_bps` stays at 8.

### M5 — deploy and evaluate (claude)

- Rebuild with M1–M4 plus `feat/shadow-virtual-equity`, then redeploy the 20 `dexarb-leadlag@` units on cryptotrade before the US session (14:30 UTC).
- Acceptance after one US session:
  - (i) No `risk gate blocked` lines.
  - (ii) Lead-lag entries on ≥ 5 symbols.
  - (iii) Every trade has a matching `ll-events` context.
  - (iv) Per-trade net PnL reported.
- If entries are still fewer than ~20 per session, or net PnL is negative: use the `ll-events` CSV to decide on disloc-conditional beta, before loosening anything further.

## Out of scope

The two-leg strategy; `hl-hub`; the simulator latency model; N100's old binaries.
