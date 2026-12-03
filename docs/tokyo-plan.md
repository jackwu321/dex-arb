# Tokyo Calibration Plan — As Built (branch `feat/tokyo-calibration`, base `feat/lead-lag-arb` @ `0922fe9`)

Owner/reviewer: `@myresearch-claude` · Implementer: `@myresearch-agy` · Channel: yobiru Friends.
Host: AWS `ap-northeast-1c` (`c7i.2xlarge`).
Input data (NOT committed, git-excluded): `data/n100-minutes/minutes-L-<SYM>.csv` — 25 symbols, ~27 h of 1-minute premium bars.

Ground rules
- Repo is PUBLIC and its README promises "no strategy included". Commit tools, engine logic, defaults and
  docs; do **not** commit tuned per-symbol numbers or market data. Generated configs go to `calib/` (git-excluded).
- `lead_lag.enabled: false` path stays byte-identical in behaviour unless opted into new keys (existing tests green).
- Small, reviewable commits; `cargo test --release` green after each; new behaviour has tests.
- Never send real orders; never read `.env`/keys. Shadow / record-only runs only.

## Tokyo facts (measured 2026-12-03 from this box; used as defaults/assumptions)

| item | value |
|---|---|
| HTTPS RTT, warm keep-alive | HL ~2–3 ms (p90 8), Lighter ~5–6 ms |
| Lighter WS book age (recv − exchange ts) | ~3 ms |
| HL WS `bbo` age (recv − block `time`) | p50 ~225 ms, p90 ~300 ms (same for BTC → HL public pipeline, not network) |
| HL WS `l2Book` (`fast:true`) age | p50 ~270–300 ms, p90 ~400 ms (slower than bbo) |
| HL order→fill (not measured; needs a live order) | assume ~150 ms block inclusion, configurable |
| Lighter Standard account | 0 / 0 bps fees (API `taker_fee`/`maker_fee` = 0), ~300 ms taker delay |
| XYZ taker fee | 0.9 bps for symbols with `growthMode: enabled` (HL `meta` dex=xyz); otherwise ~9 bps (e.g. non-growth assets) |
| HL WS limit | **15 connections per IP** (`1008 Cannot open more than 15 connections`) |
| Lighter WS limit (documented) | **50 concurrent WS/IP** Standard (255 Premium/Builder with 1,000+ staked LIT), 1,000 subs/IP, 200 client msgs/min/IP |

---

## Task 1 — Two-Leg: Per-Symbol Bands & 20-Symbol Tokyo Hub (As Built)

- **1.1 Calibration tool (`tools/calibrate_bands.py`, `tools/test_calibrate_bands.py`)**:
  - Stdlib-only Python CLI with `--check-growth` (read-only HL `/info` `meta` check) and two modes:
    1. **Tick BBO mode** (`--bbo-dir`, reads engine recorder `bbo-<SYM>.csv`): requires executable edge `>= B` to persist for `persist_sec` (default 0.3 s) and settles the hedge leg at Lighter price at `t + hedge_latency_ms` (default 350 ms).
    2. **Minute-bar mode** (`--minutes`): reports **both** optimistic (bar-max) and conservative (`min(max, mean + 2.5*std)` excursion cap + 1.5 bps/leg hedge-latency haircut) estimates, and uses the **conservative** estimate for `B*` and top-N ranking.
  - Hard-excludes symbols without `growthMode: enabled` or with non-positive conservative net edge; writes reports + per-symbol YAML snippets into git-excluded `calib/`.
- **1.2 Narrowable rolling band (`thresholds.band_min_bps`)**:
  - Optional `thresholds.band_min_bps` overrides the rolling-band clamp floor (default `None` preserves existing behaviour: floor = configured band). Validated: must be `> 0`, `<= band_max_bps`, and requires `thresholds.band_k` (otherwise raises `ConfigError`).
- **1.3 Local HL WS multiplexer (`src/bin/hl_hub.rs`, `src/feeds/hl_hub.rs`, `deploy/`, `docs/tokyo-runbook.md`)**:
  - Multiplexes all local engines' `l2Book`/`bbo` subscriptions over `<= 2` upstream HL sockets and re-serves identical frames on `ws://127.0.0.1:<port>` with latest-frame replay on client reconnect, slow-client drop (`CLIENT_QUEUE_CAP=256`), clear upstream disconnect logging, and optional `--close-clients-on-upstream-disconnect`.
  - Configurable HL WS URL via `entropy.ws_url` and CLI `--hl-ws-url` (CLI overrides YAML; default unchanged).
  - Systemd units (`deploy/hl-hub.service`, `deploy/entropy-lighter@.service`) with `After=`/`Requires=` ordering.
  - Lighter per-IP WS limit verified from docs (50 Standard / 255 Premium); 20 LIVE engines use ~40 sockets (under 50, no Lighter hub needed unless scaling past ~22–25 LIVE engines).
- **1.4 Keepalive ping-timeout churn (`src/feeds/mod.rs`)**:
  - Root cause found and fixed: `pong_deadline` was dropped/re-created on every `select!` iteration (cancel-safety race), and incoming peer `Ping` frames were not flushed promptly. Fixed with persistent `pong_deadline` handling and explicit pong flush, with regression tests in `tests/r_c.rs`.

---

## Task 2 — Lead-Lag: Exchange-Time Alignment, Latency Realism & Fee Guard (As Built)

- **2.1 Exchange-time alignment & feed age (`src/feeds/lighter.rs`, `src/engine/mod.rs`, `src/lead_lag/*`)**:
  - Wired Lighter's parsed `timestamp` into `FrameStamp.ex_ts_ms` (previously `None`), matching HL's `time`.
  - `BookSample` carries `ts` (exchange time when present, fallback `recv_ts`), `recv_ts`, and `ex_ts`. CCF/LLR grid, structural basis, and impulse/empirical tracker align on `ts` (`min(latest_E.ts, latest_H.ts)`).
  - Per-venue feed age `recv - ex_ts` tracked as rolling p50/p90 and displayed in `[LL]` status suffix (`age E .../..ms H .../..ms`).
- **2.2 Latency-aware edge & staleness (`src/config.rs`, `src/lead_lag/{estimator,signal,engine,mod}.rs`)**:
  - Configurable `lead_lag.entropy_order_latency_ms` (default `150.0`) and `lead_lag.hedge_order_latency_ms` (default `305.0`), plus cold-start feed-age priors `lead_lag.entropy_feed_age_prior_ms` (default `225.0`), `lead_lag.hedge_feed_age_prior_ms` (default `5.0`), and `lead_lag.min_feed_age_samples` (default `50`).
  - Online `exec_latency_sec = follower_feed_age + order_latency_sec`, using the configured prior until `min_feed_age_samples` exchange-stamped frames exist, then measured rolling p50.
  - Empirical follow-through probes measure follower capture from `t0 + exec_latency` to `t0 + horizon`; `require_empirical_edge` gates on post-latency hit/beta.
  - Entry gates: fails closed with `SkipReason::LatencyUnknown` (`latency_unknown`) when `require_empirical_edge` is true and catch-up lag is unmeasured (`0`), rejects `catchup_lag <= exec_latency` with `SkipReason::LatencyTooHigh`, and rejects insufficient remaining move with `SkipReason::EdgeGoneAfterLatency`.
  - Exchange-time staleness gates `max_leader_ex_age_ms` / `max_follower_ex_age_ms` (default `1500.0` ms, so HL's normal ~300 ms p90 age is never flagged stale).
- **2.3 Shadow realism (`src/shadow.rs`, `src/main.rs`, `config-lead-lag.example.yaml`, `docs/tokyo-runbook.md`)**:
  - Added `--sim-feed-comp` (alias `--sim-latency-feed-comp`) which adds live `OrderBook::lag_sec` (clamped `[0, 5s]`) to `--sim-latency-entropy-ms` / `--sim-latency-hedge-ms` before walking the book.
- **2.4 Replay validation (`tests/m_lead_lag_shadow.rs`)**:
  - Added offline synthetic replay tests verifying: (a) pure 225 ms HL feed-delay shift with identical exchange-time price paths produces `leader == None` and 0 entries; (b) a true 1 s exchange-time lag still trades; (c) catch-up lag `<= exec_latency` skips with `latency_too_high`.
- **2.5 Fee realism & startup guard (`src/venue/{mod,hl}.rs`, `src/shadow.rs`, `src/engine/{mod,startup,scan}.rs`, `src/lead_lag/{mod,engine}.rs`, `src/config.rs`)**:
  - `entropy.taker_fee_bps` defaults to `0.9` bps.
  - `HlVenue::load_market` parses `growthMode` and `deployerFeeScale` from HL `meta` (`4.5 * (1 + scale)` bps, `0.1x` when `growthMode == "enabled"` -> `0.9` vs `9.0` bps on `xyz`) and exposes `Venue::fetch_live_taker_fee_bps` (forwarded by `ShadowVenue`, zero extra HTTP round trip after `load_market`).
  - Controlled by `entropy.fee_guard: auto|block|warn|off` (default `auto`): `auto` blocks NEW OPENS on `dex: xyz` when `configured < live` and warns only on other dexes; `block` always blocks; `warn` warns only; `off` skips the check. Closes/exits remain allowed (two-leg reducing closes are also capped to existing position so they cannot flip through zero). Lookup errors warn only.

---

## Deviations from Initial Plan

1. **Minute-bar conservative calibration + tick mode (Task 1.1 / Review A1)**: added both a tick BBO mode (`persist_sec` + `hedge_latency_ms`) and a conservative minute-bar estimator (`min(max, mean + 2.5*std)` + 1.5 bps/leg haircut) used for `B*` and ranking, alongside optimistic max-bar numbers.
2. **Online latency with cold-start priors (Task 2.2 / Review R2)**: rather than a single static `exec_latency_ms`, `exec_latency_sec` combines per-venue `order_latency_ms` with a cold-start `feed_age_prior_ms` (HL 225 ms, Lighter 5 ms) until `min_feed_age_samples` (50) arrive, then switches to measured rolling p50.
3. **Fail-closed unmeasured lag (Review R1)**: added `SkipReason::LatencyUnknown` (`latency_unknown`) so unmeasured catch-up lag fails closed whenever `require_empirical_edge` is true (preserving open behaviour when `require_empirical_edge` is false).
4. **Scoped `entropy.fee_guard` modes (Task 2.5 / Review R3)**: live HL `meta` for `dex=io` also returns `growthMode: enabled` / `deployerFeeScale: 1.0`, which would block legitimate `io` configs using 0.1 bps Entropy rebates. Added `entropy.fee_guard: auto|block|warn|off` (default `auto` = block on `xyz`, warn-only on other dexes; accepts both quoted `"off"` and YAML 1.1 unquoted `off`).
5. **CLI flag naming (Task 2.3)**: exposed `--sim-feed-comp` as the primary flag with `--sim-latency-feed-comp` as an accepted alias.

---

## Verification & Smoke Results (2026-12-03)

- **Calibration run (aggregate only — per-symbol outputs kept in git-excluded `calib/`)**:
  - 25 symbols evaluated (~27 h minute bars, `dex: xyz`, `--check-growth`): **20 selected**, **0 below cutoff**, **5 excluded** (1 non-growth-mode, 4 negative conservative edge).
  - Selected `B*` (conservative) range: **6.0–11.0 bps** (median **6.5 bps**).
  - Conservative aggregate: **165.3 RT/day** (median 5.5/sym), **1311.6 net bps/day** ($13.12/day per $100 notional/sym) vs optimistic **471.1 RT/day**, **4847.1 net bps/day** ($48.47/day per $100 notional/sym).
- **Hub smoke (A2 — PASS)**:
  - `hl-hub` + 20 `--record-only` engines on Tokyo for **615 s**: **2 upstream HL sockets**, **0 × `1008`**, **0 × `1011`**, **0 disconnects**.
- **Lead-lag Tokyo shadow smoke**:
  - Running on Tokyo via reviewer with new defaults; results to be summarized in PR body.
- **Automated tests**:
  - `cargo test --release --no-fail-fast`: all tests green (only pre-existing 1-ULP platform libm failure `a_numerics::log10_matches_libm` + 1 ignored `a_numerics::bulk_python_cross_check`).
  - `python3 -m unittest -v tools/test_calibrate_bands.py`: 6/6 passed.
