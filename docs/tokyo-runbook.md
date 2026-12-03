# Tokyo Multi-Symbol Runbook (`ap-northeast-1`)

Operational guide for calibrating bands and running 20 two-leg `entropy-arb-rs` engines from Tokyo behind the local Hyperliquid feed hub (`hl-hub`).

> **Public-repo hygiene:** Keep recorded market data (`data/`), calibrated outputs (`calib/`), `.env`, and production per-symbol `config-<SYM>.yaml` files outside git. Never commit tuned per-symbol parameters or keys.

## 1. Venue Connection & Rate Limits (Tokyo Facts)

| Venue | Measured Tokyo RTT / Feed Age | Per-IP WebSocket Limit | Connections Used (20 LIVE engines) |
|---|---|---|---|
| **Hyperliquid (XYZ)** | HTTPS ~2–3 ms; WS `bbo` age p50 ~225 ms, `l2Book` p50 ~270–300 ms | **15 concurrent WS / IP** (`1008 Cannot open more than 15 connections`); 1,000 subs/socket | **≤ 2** via `hl-hub` (40 subs across 2 shards = 20 subs/socket) |
| **Lighter (mainnet)** | HTTPS ~5–6 ms; WS book age ~3 ms | **50 concurrent WS / IP** (Standard; **255** for Premium/Builder with 1,000+ staked LIT); 1,000 subs/IP; **200 client msgs/min/IP** (`subscribe`/`auth`/`ping`) | **40** (1 `LighterBookFeed` + 1 `LighterAccountFeed` per LIVE engine; 20 in `--record-only`/shadow) |

**Lighter scaling note:** 20 LIVE two-leg engines use ~40 Lighter WS connections (under the 50 Standard limit, with a small buffer for overlapping account-feed reconnects). If scaling past **~22–25 LIVE engines** on a single IP (e.g., adding 10 LIVE lead-lag engines = ~60 Lighter sockets), either upgrade to a Lighter Premium/Builder account (255 WS/IP), spread across a second IP, or add a Lighter book-feed hub.

## 2. Build Binaries

```bash
cargo build --release --bin entropy-arb-rs --bin hl-hub
install -m 0755 target/release/entropy-arb-rs /opt/bot/bin/entropy-arb-rs
install -m 0755 target/release/hl-hub /opt/bot/bin/hl-hub
```

## 3. Calibrate Per-Symbol Bands (Two-Leg)

Run the stdlib-only calibration script on recorded `minutes-L-<SYM>.csv` files. Pass `--check-growth` to query HL `/info` (`meta`, read-only) and automatically exclude symbols without `growthMode: "enabled"` (whose XYZ taker fee is ~9 bps/leg instead of 0.9 bps/leg):

```bash
python3 tools/calibrate_bands.py \
  --minutes data/n100-minutes \
  --out calib \
  --dex xyz \
  --check-growth \
  --top-n 20
```

Outputs (git-excluded under `calib/`):
- `calib/report.md` & `calib/report.json`: ranked table, floors, `B*`, opportunities/day, round-trips/day, expected net bps/day.
- `calib/sweep.csv`: candidate-band sweep per symbol.
- `calib/top20.txt`: top 20 selected symbols.
- `calib/snippets/thresholds-<SYM>.yaml`: ready-to-merge `thresholds:` block (`upper_bps`, `lower_bps`, `band_k`, `band_window_h`, `band_min_bps`, `band_max_bps`, `midline_window_h`, `exit_min_edge_bps`).

Merge each snippet into `/opt/bot/config-<SYM>.yaml`, ensuring:
- `entropy.dex: xyz`
- `entropy.taker_fee_bps: 0.9` (only for `growthMode: enabled` symbols)
- `entropy.ws_url: ws://127.0.0.1:8787` (or pass `--hl-ws-url ws://127.0.0.1:8787` on the CLI; CLI overrides YAML)
- `hedge.taker_fee_bps: 0.0` (Lighter Standard)

## 4. Deploy `hl-hub` + Engine Units (systemd)

```bash
sudo cp deploy/hl-hub.service /etc/systemd/system/hl-hub.service
sudo cp deploy/entropy-lighter@.service /etc/systemd/system/entropy-lighter@.service
sudo systemctl daemon-reload

# Start the hub first and confirm it is listening on 127.0.0.1:8787
sudo systemctl enable --now hl-hub.service
sudo systemctl status hl-hub.service

# Enable and start the selected symbols (stagger slightly to avoid bursty Lighter subscribe messages)
for sym in $(cat calib/top20.txt); do
  sudo systemctl enable --now "entropy-lighter@${sym}.service"
  sleep 1
done
```

## 5. No-Key `--record-only` Smoke Test

Before going live (or after an upgrade), verify the hub + engines without keys or orders:

```bash
mkdir -p /tmp/hl-smoke
./target/release/hl-hub --listen 127.0.0.1:8787 --upstream-sockets 2 --status-interval-sec 15 \
  > /tmp/hl-smoke/hub.log 2>&1 &
HUB_PID=$!

# Start one or more engines pointing at the local hub:
./target/release/entropy-arb-rs --record-only --symbol NVDA --hedge lighter \
  --config config-NVDA.yaml --hl-ws-url ws://127.0.0.1:8787 \
  --log-dir /tmp/hl-smoke --live-dir /tmp/hl-smoke &
```

Confirm in `/tmp/hl-smoke/hub.log`:
- `[HL-HUB] listening on ws://127.0.0.1:8787 -> wss://api.hyperliquid.xyz/ws (2 upstream shards)`
- `[HL-HUB/shard-0] connected ...` and `[HL-HUB/shard-1] connected ...` (no `1008` errors)
- `[HL-HUB] status: clients=N subs=2N shards_up=2/2 relayed=... slow_drops=0`

And in each engine log:
- `[XYZ] connected (official ws, xyz:<SYM>)`
- `[XYZ] snapshot: <B> bids / <A> asks`
- `[LIGHTER] snapshot: <B> bids / <A> asks`

## 6. Monitoring & Troubleshooting

- **Hub status line** (`/opt/bot/logs/hl-hub.log`, every 60 s):
  - `shards_up=2/2` — both upstream shards healthy.
  - `slow_drops=0` — if non-zero, a local engine stalled reading its WS queue (`CLIENT_QUEUE_CAP=256`) and was cleanly disconnected so it reconnects with a fresh snapshot without blocking peers.
- **Engine restarted while hub stays up:** reconnecting engines immediately receive `subscriptionResponse` plus the hub's cached latest `l2Book`/`bbo` frame (from the live upstream connection), avoiding cold-book delays.
- **Upstream HL disconnect:** `hl-hub` clears cached frames for the affected shard, reconnects with exponential backoff (`1s -> 30s`), and automatically re-subscribes all active symbols on that shard.
- **Keepalive timeout churn (`1011 keepalive ping timeout`):** check `hl-hub.log` and engine logs; `hl-hub` immediately replies to both WebSocket protocol `Ping` frames and HL JSON `{"method":"ping"}` frames, eliminating local ping timeouts, while holding only 2 upstream HL sockets.
- **Startup fee guard (`[FEE-GUARD]`):** at startup, the engine checks HL `meta` (`growthMode` / `deployerFeeScale`) for builder dex symbols (`xyz` effective taker fee = `4.5 * (1 + deployerFeeScale)` bps, or `0.1x` when `growthMode == "enabled"` -> `0.9` bps vs `9.0` bps). Controlled by `entropy.fee_guard: auto|block|warn|off` (default `auto`: blocks NEW OPENS on `dex: xyz` when `configured < live`, warns only on other dexes such as `io` rebate configs; `block` always blocks; `warn` warns only; `off` skips the check). When blocked, both two-leg (`fee_guard` block + close-only cap) and lead-lag (`fee_guard` skip) refuse new opens while still allowing reducing closes / exits. If the live lookup errors, it warns and continues.

## 7. Lead-Lag Shadow Realism (Tokyo)

HL's public WebSocket `bbo` arrives ~225 ms p50 (~300 ms p90) after block time even from Tokyo, whereas Lighter arrives in ~3 ms. Earlier N100 shadow runs used `--sim-latency-entropy-ms 80 --sim-latency-hedge-ms 350` without feed-age compensation, which let simulated HL orders walk a book that was already ~225 ms old.

Recommended Tokyo shadow flags (for `lead_lag.enabled: true`):

```bash
./target/release/entropy-arb-rs --shadow \
  --symbol <SYM> --hedge lighter \
  --config config-ll-<SYM>.yaml \
  --hl-ws-url ws://127.0.0.1:8787 \
  --hl-address <0x...> --lighter-account-index <IDX> \
  --sim-latency-entropy-ms 150 \
  --sim-latency-hedge-ms 305 \
  --sim-feed-comp \
  --log-dir /opt/bot-ll/logs --live-dir /opt/bot-ll
```

- `--sim-feed-comp` (alias `--sim-latency-feed-comp`) adds each venue's live `OrderBook::lag_sec` (`recv - ex_ts`) to its simulated order latency before walking the book (~150 + 225 = 375 ms on XYZ; ~305 + 3 = 308 ms on Lighter). Without `--sim-feed-comp`, pass `--sim-latency-entropy-ms 375 --sim-latency-hedge-ms 308` explicitly.
- In `config-ll-<SYM>.yaml`, keep `lead_lag.entropy_order_latency_ms: 150.0`, `lead_lag.hedge_order_latency_ms: 305.0`, `lead_lag.entropy_feed_age_prior_ms: 225.0`, `lead_lag.hedge_feed_age_prior_ms: 5.0`, `lead_lag.min_feed_age_samples: 50`, and `max_leader_ex_age_ms` / `max_follower_ex_age_ms: 1500.0` (so HL's normal ~300 ms p90 feed age is never misclassified as stale).
- Check the `[LL]` status suffix (`age E 225/300ms H 3/6ms`) and skip reasons (`latency_unknown`, `latency_too_high`, `edge_gone_after_latency`) to confirm exchange-time alignment and latency filtering are active.

## 8. New Flags, Binaries & Config Keys (Tokyo Calibration Changelog)

| Area | Key / Flag / Binary | Default | Purpose |
|---|---|---|---|
| **Two-leg thresholds** | `thresholds.band_min_bps` | `None` (configured band) | Optional lower clamp for rolling band (requires `thresholds.band_k`; validated `> 0` and `<= band_max_bps`). |
| **HL WS multiplexing** | `hl-hub` binary (`--listen`, `--upstream-url`, `--upstream-sockets`, `--status-interval-sec`, `--close-clients-on-upstream-disconnect`) | `127.0.0.1:8787`, 2 shards | Local HL WS multiplexer staying under HL's 15-connections/IP cap; replays cached latest frame on reconnect. |
| **HL WS URL** | `entropy.ws_url` / CLI `--hl-ws-url` | `wss://api.hyperliquid.xyz/ws` | Point engines at local `hl-hub` (`ws://127.0.0.1:8787`); CLI overrides YAML. |
| **Startup fee guard** | `entropy.fee_guard` (`auto` \| `block` \| `warn` \| `off`) | `auto` | Compares configured `taker_fee_bps` vs live HL `meta` (`growthMode`/`deployerFeeScale`); `auto` blocks new opens on `xyz` and warns on other dexes (closes/exits always allowed). |
| **Shadow realism** | CLI `--sim-feed-comp` (alias `--sim-latency-feed-comp`) | `false` | Adds live `OrderBook::lag_sec` (`recv - ex_ts`, clamped `[0, 5s]`) to `--sim-latency-entropy-ms` / `--sim-latency-hedge-ms`. |
| **Lead-lag latency** | `lead_lag.entropy_order_latency_ms`, `lead_lag.hedge_order_latency_ms` | `150.0` / `305.0` | Configured order-to-fill latency (ms) per follower venue. |
| **Lead-lag feed-age priors** | `lead_lag.entropy_feed_age_prior_ms`, `lead_lag.hedge_feed_age_prior_ms`, `lead_lag.min_feed_age_samples` | `225.0` / `5.0` / `50` | Cold-start follower feed-age priors used in `exec_latency_sec` until `min_feed_age_samples` exchange-stamped frames arrive, then measured p50. |
| **Lead-lag ex-time staleness** | `lead_lag.max_leader_ex_age_ms`, `lead_lag.max_follower_ex_age_ms` | `1500.0` / `1500.0` | Exchange-time staleness bounds (`0` = off), tolerating HL's ~300 ms p90 Tokyo feed age. |
| **Lead-lag skip reasons** | `latency_unknown`, `latency_too_high`, `edge_gone_after_latency`, `fee_guard` | — | New entry skip reasons surfaced in logs/telemetry when lag is unmeasured (`require_empirical_edge: true`), lag `<= exec_latency`, remaining post-latency edge is insufficient, or fee guard blocks opens. |
| **Calibration tool** | `tools/calibrate_bands.py` (`--minutes`, `--bbo-dir`, `--check-growth`, `--persist-sec`, `--hedge-latency-ms`) | `minute` mode | Stdlib-only band calibration with conservative minute-bar and tick-BBO modes; outputs to git-excluded `calib/`. |

