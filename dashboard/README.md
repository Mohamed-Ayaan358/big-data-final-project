# Dashboard

Read-only local dashboard over the files the pipeline writes, plus an optional live feed from the WebSocket tracker. It never calls exchange APIs, runs pipeline scripts, or writes data.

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

Default data directory: `prod/data`. Missing files show as "no data yet", not errors.

## What it shows

- `/` is a landing page; `/app` is the live board.
- The board leads with the best spread right now and whether it is real (both legs fresh). Every pair is a $1 bar: YES ask plus NO ask against the $1 payout, spread left under the line, cost past it, stale legs hatched.
- Pipeline rail, live pairs (open one for all three pairings), matched contracts with filters, quotes (failures first), a price history chart per candidate, and matched events.

| Source | File | Written by |
|---|---|---|
| Events | `prod/data/matched_events.parquet` | `prod/events.py` |
| Markets | `prod/data/matched_markets.parquet` | `prod/markets.py` |
| Quotes | `prod/data/latest-quotes/quotes.parquet` | `prod/quotes.py` |
| Opportunities | `prod/data/latest-quotes/comparisons.parquet` | `prod/quotes.py` |
| Live prices | Kafka topic from `--live-topic` | `streaming/websockets/market_tracker.py` |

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
