# Dashboard

Read-only local dashboard over the files the pipeline writes, plus an optional live feed from the WebSocket tracker. It never calls exchange APIs, runs pipeline scripts, or writes data.

| Landing page | Live board |
|---|---|
| ![Landing page](screenshots/landing.png) | ![Live board](screenshots/live-board.png) |
| **Matched contracts** | **Phone** |
| ![Matched contracts with $1 bars and trade links](screenshots/contracts.png) | ![Live board at phone width](screenshots/phone.png) |

Screenshots are from a real run (2026-11-24, sports section): 140 matched contracts, prices refreshed every 15 s. A positive spread is gross (fees excluded) and is a candidate for review, not confirmed arbitrage.

## Produce data

The pipeline is the flow in `prod/README.md`. No API keys: it polls the public Kalshi and Polymarket REST APIs.

```bash
python prod/events.py sports      # pick event pairs
python prod/markets.py            # match markets inside each pair
python prod/quotes.py             # keeps polling about every 15 s; a new quotes/ directory each cycle
python prod/kafka.py              # optional
```

`prod/dashboard.py` is the teammates' separate Streamlit view. This dashboard is read-only: it only reads `prod/data` and never starts or stops the pipeline.

## Install and run

The UI is a React + Vite + Tailwind app in `dashboard/web/`. Build it once; the server serves `dashboard/web/dist/`.

```bash
cd dashboard/web && npm ci && npm run build && cd ../..
python -m pip install -r dashboard/requirements.txt
python dashboard/server.py                 # http://localhost:8050  (/ landing page, /app live board)
python dashboard/server.py --data-dir path/to/data --port 8080
```

To show live prices, install `confluent-kafka` and pass the broker and the topic the tracker writes to:

```bash
python -m pip install confluent-kafka
python dashboard/server.py --kafka-broker localhost:9092 --live-topic pres2028
python streaming/websockets/market_tracker.py pres2028 "slug-vance,slug-newsom" "-,-" "Vance,Newsom"
```

Both flags are required. Without them the live feed stays off. Without `confluent-kafka` the server still runs and reports the live feed as disabled.

For UI development run `npm run dev` in `dashboard/web` (it proxies `/api` to port 8050).

Default data directory: `prod/data`. Missing stage directories show as "no data yet", not errors.

## What it shows

- `/` is a landing page; `/app` is the live board.
- The board leads with the best spread right now and whether it is real (both legs fresh). Every pair is a $1 bar: YES ask plus NO ask against the $1 payout, spread left under the line, cost past it, stale legs hatched.
- Pipeline rail, live pairs (open one for all three pairings), matched contracts with filters, quotes (failures first), a price history chart per candidate, and matched events.

| Source | Directory under `prod/data` | Written by |
|---|---|---|
| Events | `events/published/<uuid>/` | `prod/events.py` |
| Markets | `markets/published/<uuid>/` (one per event per run) | `prod/markets.py` |
| Quotes | `quotes/snapshots/<uuid>/` | `prod/quotes.py` |
| Opportunities | `quotes/comparisons/<uuid>/` | `prod/quotes.py` |
| Live prices | Kafka topic from `--live-topic` | `streaming/websockets/market_tracker.py` |

Every pipeline run writes a new Spark parquet directory named by a 32-character hex uuid; nothing is overwritten. The server resolves sources on every request:

- Events, quotes and opportunities read the newest directory (by mtime). A directory counts only if it holds `_SUCCESS`, which Spark writes last, so half-written output is skipped. Names must be 32 lowercase hex characters, symlinks are skipped, and each path must resolve inside the data directory.
- Markets read every complete directory (newest 200 at most) and keep one row per `match_id`, from the newest directory.
- A missing or empty stage shows as "no data yet". `modified_at` is the chosen directory's mtime. The opportunities response also has `checked_at`.
- `history/*.parquet` (the Kafka archive) is not read.

A comparison row is `live_candidate` only if `is_candidate` is true and `(now - directory mtime) + max_fetch_age_seconds <= 120`, the same rule as `prod/dashboard.py`. The UI treats a positive spread that is not `live_candidate` as stale, never as an opportunity. Prefer `spread_after_buffer` over `gross_spread`.

`kalshi_trade_url` and `polymarket_trade_url` are untrusted. The server passes one through only if it is `https`, has no userinfo or port, and its host is `kalshi.com`, `polymarket.com` or a subdomain of either. Otherwise it sends null. The UI shows them as "Open on Kalshi / Polymarket" links. The dashboard never places orders.

Parquet sources may be Spark directories. List and map columns (such as embeddings) are not shown.

## Live feed

- One background thread consumes the topic with a fresh consumer group and reads from the earliest offset.
- Every message is untrusted. It must be at most 64 KB, valid JSON, and have a candidate name of 1 to 200 characters. Each price must be a finite number from 0 to 1, or null. Any other message is dropped.
- The server keeps the latest state for up to 500 candidates and the last 500 points per candidate, in memory only. A restart clears it.
- Spreads are computed on the server and are gross: fees are excluded, and NO asks are implied from YES bids.
- A row is `stale` when the oldest venue timestamp behind its best spread is more than 120 s old, or unknown. Stale rows are never flagged as candidates. The tracker sends only on price change, so quiet markets show as stale.

## Security notes

- Binds to `127.0.0.1` by default. A non-loopback `--host` prints a warning.
- Only `localhost`, `127.0.0.1`, and `[::1]` (with the port) are accepted in the Host header.
- Strict Content-Security-Policy (`default-src 'none'`; the only external origins are `stream.mux.com` and `*.mux.com`, for the landing page video, which also needs `blob:` for media and workers), no CORS headers, and `no-store` caching on API responses.
- Only GET is served. Static files come from a whitelist built once at startup by walking `web/dist`, so no URL can read other paths.
- The only outbound connection is the optional local Kafka consumer, and only when both live flags are set.
- Tracker data is rendered by React as text; the app has no HTML sinks. Errors return a generic message; details go to the server log only.

Tests: `python -m unittest dashboard/test_server.py -v` from the repo root.
