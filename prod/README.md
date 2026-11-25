# Prediction-market pipeline

Discover contracts first; start price tracking when ready:

```text
Event APIs -> events.py
                 | Kafka: matched-events
Contract APIs -> markets.py
                 | Kafka: matched-markets
Price APIs -> quotes.py (Start live updates: fetch once)
                 | Kafka: quote-updates
              kafka.py -> Latest Parquet -> Dashboard
```

Then keep prices and comparisons live:

```text
Kafka: matched-markets (contract IDs)
    |
market_tracker.py <- WebSocket prices
    | Kafka: market-ticks
live_quotes.py (Spark comparisons)
    | Kafka: quote-updates
kafka.py -> Update latest Parquet -> Dashboard
```

The tracker and `quotes.py` read the same `matched-markets` topic. The dashboard
also reads `market-ticks` directly for its live cards and chart.

`quotes.py` saves the initial snapshot and exits. The tracker subscribes to every
published contract pair using its Kalshi ticker and Polymarket YES/NO token IDs.
WebSocket books supply subsequent prices **and sizes**; there is no REST price timer.
`live_quotes.py` reads `market-ticks`, updates the latest price per contract and
uses Spark to recalculate both cross-exchange YES/NO directions. It publishes
quotes/comparisons to `quote-updates`, where `kafka.py` updates the latest Parquet rows for the dashboard.
It makes no REST price requests.

## Run

Requires Python 3.11, compatible Java, Node.js and Kafka on `127.0.0.1:9092`.
From the repository root:

```bash
python3 -m pip install -r prod/requirements.txt
unset SPARK_HOME
(cd dashboard/web && npm ci && npm run build)
python3 dashboard/server.py
```

Put the Kalshi key download in `.secrets/kalshi-key.txt` (ignored by Git),
or set `KALSHI_KEY_FILE`. Kalshi WebSockets require this key.
Open **http://localhost:8050/app**, choose a section and click **Refresh contracts**.
When discovery finishes, click **Start live updates** for prices.
**Stop live updates** stops the workers. **Run details** shows progress and errors.
In **Run details**, `[QUOTE FETCH]` records the one-time REST fetch’s start/finish
in New York time, unique request count, errors and elapsed seconds. The final line
also shows total startup-stage time, including matching-input processing and comparisons.
`[WEB SOCKET CALL]` shows each exchange's connection state,
New York timestamps, received JSON size, message/book-update counts and time
since its last book update. `[WEB SOCKET DATA]` shows the latest actual book received,
including its receive time, title, contract ID, prices and sizes (prices are in dollars). Status logs refresh every 10 seconds; this is not price polling.
Every 10 seconds, the tracker confirms socket health with a ping/pong (plus Polymarket’s `PING`). These checks renew connection health without changing the recorded price-update time; they are not REST price requests. Missing confirmations expire after 45 seconds.
The button does not start Kafka. The screen refreshes saved data every 15 seconds;
this does **not** request exchange prices.

## Run files separately

First run these in order:

```bash
python3 prod/events.py sports   # or politics / all
python3 prod/markets.py
python3 prod/quotes.py          # startup prices once, then exits
```

Then keep each of these running in its own terminal:

```bash
python3 prod/market_tracker.py  # contract IDs come from Kafka automatically
python3 prod/live_quotes.py    # Spark comparisons of WebSocket updates
python3 prod/kafka.py          # updates current Parquet rows by ID
```

Use either the dashboard controls or manual commands, not both at once.
The original explicit-list tracker command is still supported **on a separate topic**; it cannot write its old format into the pipeline topics:

```bash
python3 prod/market_tracker.py TOPIC POLY_SLUGS KALSHI_TICKERS NAMES --kalshi-key-file PATH
```

## New contracts and output

- Use **Find sections** to save source categories/tags in `prod/data/sections.json`. Saved section keys work as arguments to `events.py` and `pipeline.py`; they are not limited to Sports/Politics.
- **Refresh contracts** works independently of live prices. It saves pairs in `prod/data/matched_pairs.json` and sends new pairs through Kafka. Already saved pairs are skipped for publishing. A running tracker subscribes automatically; otherwise start live updates later. Progress appears in Run details (`prod/data/discovery.log`).
- Equivalent terminal commands: `python3 prod/discover.py sections`, then `python3 prod/discover.py markets SECTION`. Start prices separately with `python3 prod/pipeline.py SECTION`. Only sections with references on both exchanges are selectable; matching limits in `settings.py` still apply. Tags are search scopes, not proof of equivalent contracts.
- The tracker uses **all published pairs above the threshold**; discovery's top-event limit still controls which events reach market matching. Change it in `settings.py` to expand coverage.
- Polymarket YES and NO keep separate prices, quantities and timestamps. A missing side stays blank. Quiet books stay valid while their connections are healthy. Empty books, lost sockets or sequence gaps invalidate prices; reconnects request fresh snapshots.
- Kalshi books contain YES/NO bids. Each executable ask is `1 − best opposite-side bid`, with that level's available size. This is not `1 − YES ask`.
- Settings: `settings.py`. Three Kafka partitions by default; keys keep each pair's updates ordered.
- Saved pairs: `prod/data/matched_pairs.json`; active tracker IDs: `prod/data/tracked_pairs.json`; latest price cache: `prod/data/quote_cache.json`, updated by `live_quotes.py`.
- Current Parquet data: `prod/data/latest/`. Rows are keyed by exchange/contract ID or match/direction; fixed filenames are replaced atomically, with at most 1,000 rows per file. No full Spark price snapshot is appended each cycle.
- Old `history/` and Spark price backups are preserved offline. Once current-data mode starts, they cannot replace the dashboard’s current prices. A writer lock prevents two local savers from updating the same files.
- A candidate requires positive spread, available quantity and valid books on healthy streams. Healthy unchanged books do not go grey. Missing books, disconnected streams or missing health confirmations do; actual fees and settlement equivalence still need validation. No orders are placed.

## Checks

```bash
python3 -m unittest discover -s prod/tests -p 'test_*.py'
python3 -m unittest discover -s dashboard -p test_server.py
```

This is a local pipeline, not a proven high-frequency trading system.
Future feature: **relational bets**.
