# Big Data Final Project

Compare real Kalshi and Polymarket contracts and screen their prices for potential arbitrage.

**Backend:** `prod/` — event discovery, Spark matching, Kafka and Parquet backups.

**Frontend:** `dashboard/web/` — React dashboard served by `dashboard/server.py`.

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

## Run

Requires Python 3.11, compatible Java, Node.js and a running Kafka broker at `127.0.0.1:9092`.
Run from the repository root:

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r prod/requirements.txt
docker run -p 9092:9092 apache/kafka:4.4.0
(cd dashboard/web && npm ci && npm run build)
python dashboard/server.py
```
Suggested Method:
See the [Docker Guide](./infra/README.md) for building a preconfigured unified image

![Landing page](./dashboard/screenshots/landing.png)

Open **http://localhost:8050/app**, choose a section and click **Refresh contracts**.
When discovery finishes, click **Start live updates** for prices.
**Stop live updates** stops the workers. **Run details** shows progress and errors.
The dashboard does not start Kafka.

![Live board](./dashboard/screenshots/live-board.png)

In **Run details**, `[QUOTE FETCH]` shows the one-time REST fetch's start/finish
in New York time, request/error counts and elapsed seconds. `[WEB SOCKET CALL]`
shows timestamped connection health and data counts; `[WEB SOCKET DATA]` shows the
latest actual book, title, prices, sizes and receive time. Status summaries refresh
every 10 seconds; they do not poll exchange prices.

![Paired contracts](./dashboard/screenshots/contracts.png)

## What each stage does

1. **`events.py` — discover events.** Fetches event metadata from both exchanges,
   scores title/subtitle similarity with Spark, and publishes the top event pairs
   to `matched-events`. Defaults: 2,000 events per exchange and 10 event pairs.
2. **`markets.py` — match contracts.** Reads those event pairs, fetches their
   contracts and publishes the best Polymarket match per Kalshi contract above
   **0.9 similarity** to `matched-markets`. It preserves the Kalshi ticker and
   separate Polymarket YES/NO token IDs. Similarity does not verify settlement rules.
3. **`quotes.py` — seed prices once.** Reads the matched contracts from Kafka,
   fetches each unique contract's initial prices through REST, saves the tracked
   IDs and price cache, and publishes initial quotes/comparisons to `quote-updates`.
   **It then exits; there is no repeating REST price timer.**
4. **`market_tracker.py` — collect live prices.** Uses those contract IDs to
   subscribe to exchange WebSockets and publishes price/size updates to `market-ticks`.
   New pairs arriving through `matched-markets` expand its subscriptions automatically.
5. **`live_quotes.py` — compare live prices.** Reads `market-ticks`, updates the
   latest quote per contract and uses Spark to compare YES on one exchange with
   NO on the other, in both directions. Results go to `quote-updates`.
   It makes no REST price requests. Polymarket YES and NO arrive independently;
   missing prices stay blank rather than becoming zero. Quiet prices stay valid
   while connection health is confirmed; no price change alone causes greying.
6. **`kafka.py` — update current results.** Upserts `quote-updates` into the latest
   Parquet data by contract/pair ID. The dashboard reads it for quotes/comparisons
   and also reads `market-ticks` for its live feed. Its 15-second screen refresh does not call exchange price APIs.

Discovery and matching run independently through **Refresh contracts**.
**Start live updates** loads saved pairs, calls `quotes.py` once, and starts WebSockets.
**Stop live updates** stops price workers without cancelling discovery.

**Find sections** saves Kalshi categories and Polymarket tags in `prod/data/sections.json`
and updates the dropdown. **Refresh contracts** works with live prices stopped:
it saves pairs in `prod/data/matched_pairs.json` and publishes new IDs to Kafka.
A running tracker subscribes automatically; otherwise start prices later.
It runs `events.py -> Kafka matched-events-refresh -> markets.py -> Kafka matched-markets`.
Discovery never calls `quotes.py`. New pairs added during live tracking receive WebSocket snapshots.
The dropdown and search commands accept only sections with references on both exchanges.
Shared section labels are search scopes, not proof of equivalent contracts. Matching limits still apply.

## Data and checks

- Saved pairs: `prod/data/matched_pairs.json`; active tracker IDs: `prod/data/tracked_pairs.json`; latest prices: `prod/data/quote_cache.json`.
- Current quotes/comparisons: `prod/data/latest/` (at most 1,000 records per file). Updates replace existing rows/files; old backups remain outside the current view.
- The dashboard loads updated Parquet records and keeps the latest comparison for each trade direction.
- A candidate needs a positive spread, available size and valid books and healthy streams on both legs. Fees and settlement rules still need validation; no orders are placed.
- Earlier implementations and notebooks: [Backups/](Backups/).

```bash
python3 -m unittest discover -s prod/tests -p 'test_*.py'
python3 -m unittest discover -s dashboard -p test_server.py
```

[Pipeline commands and settings](prod/README.md) · [Dashboard options](dashboard/README.md) · [Docker setup](infra/README.md)

Future feature: relational bets between related events.
