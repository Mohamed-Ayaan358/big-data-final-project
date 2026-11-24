# Prediction-market pipeline

```text
Event APIs → events.py
               ↓
     Kafka (helpers/kafka.py)
               ↓
           markets.py
               ↓
     Kafka (helpers/kafka.py)
               ↓
           quotes.py  ←──(REST polling today; WebSocket via market_tracker.py)
               ↓
     Kafka (helpers/kafka.py)
               ↓
      kafka.py → Parquet → dashboard/server.py → React frontend
```

`market_tracker.py` is the WebSocket price collector. It streams live Yes/No
buy prices from Polymarket and Kalshi into Kafka. See
[Live price tracking via WebSockets](#live-price-tracking-via-websockets).

## Run

Requires Python 3.11, compatible Java and a running Kafka broker.
`websockets` must be 14 or newer (needed for `additional_headers`); `cryptography`
is only used when Kalshi is enabled.
From the repository root:

```bash
python3 -m pip install -r prod/requirements.txt   # includes the WebSocket tracker's dependencies
unset SPARK_HOME
(cd dashboard/web && npm ci && npm run build)
python3 dashboard/server.py
```

Open **http://localhost:8050/app**, choose **Sports**, **Politics** or **All**,
then click **Start live updates**.
The section also filters saved results. **Stop live updates** stops the workers.
Check **Run details** for progress or errors. The button does not start Kafka.

## Run files separately

```bash
python3 prod/events.py sports   # or politics / all
python3 prod/markets.py
python3 prod/quotes.py          # keeps refreshing prices
```

In another terminal:

```bash
python3 prod/kafka.py           # keeps saving Kafka updates
```

Use either the dashboard controls or manual commands, not both at once.

## Live price tracking via WebSockets

`market_tracker.py` streams live Yes/No buy prices from Polymarket and Kalshi
into a single Kafka topic. One process tracks many candidates (or outcomes) of
the same event. Each candidate gets its own partition, assigned automatically
in the order given. Prices are pushed over WebSockets and published whenever
they change, rather than polled on a timer.

### Usage

```bash
python market_tracker.py <topic> <poly_markets> <kalshi_markets> <names> [--bootstrap HOST:PORT] [--verbose]
```

| Argument | Description |
|---|---|
| `topic` | Kafka topic to publish to (created if missing) |
| `poly_markets` | Comma-separated Polymarket market slugs |
| `kalshi_markets` | Comma-separated Kalshi tickers. Use `-` or `none` to skip an entry |
| `names` | Comma-separated candidate names |
| `--bootstrap` | Kafka bootstrap servers (default `localhost:9092`) |
| `--verbose` | Print each message as it is sent |

The three lists must be the same length and in the same order. Names must be
unique.

### Example

```bash
python market_tracker.py pres2028 \
  "slug-vance,slug-newsom,slug-aoc" \
  "KXPRES-28-JV,KXPRES-28-GN,KXPRES-28-AOC" \
  "Vance,Newsom,AOC"
```

This publishes to `pres2028` with Vance on partition 0, Newsom on partition 1
and AOC on partition 2.

Keep the order stable between runs if downstream consumers rely on partition
numbers. The topic is expanded if it has fewer partitions than candidates, but
it is never shrunk.

### Skipping Kalshi

- Put `-` (or `none`) in the Kalshi list for any candidate with no Kalshi
  market. They still get Polymarket data, and their Kalshi fields stay `null`.
- Pass a lone `none` to skip Kalshi for everyone.
- If the credentials below are still the placeholder values, Kalshi is
  disabled for the whole run.

```bash
python market_tracker.py pres2028 \
  "slug-vance,slug-newsom,slug-aoc" \
  "KXPRES-28-JV,-,-" \
  "Vance,Newsom,AOC"
```

### Kalshi credentials

Set these environment variables (never put the key or its path in the source):

- `KALSHI_KEY_ID`: your API key ID
- `KALSHI_PRIVATE_KEY_PATH`: path to your RSA private key (default
  `kalshi_private.pem`)

For example, in PowerShell: `$env:KALSHI_KEY_ID = "..."`. Leaving
`KALSHI_KEY_ID` unset runs the tracker with Kalshi disabled.

### Message format

Each message is keyed by the candidate name, sent to that candidate's
partition, and published whenever a price changes:

```json
{
  "candidate": "Vance",
  "partition": 0,
  "polymarket": {"yes_buy": 0.31, "no_buy": 0.70, "ts": 1767000000.12},
  "kalshi":     {"yes_buy": 0.32, "no_buy": 0.69, "ts": 1767000000.05},
  "source": "polymarket",
  "ts": 1767000000.12
}
```

- Prices are in dollars (0 to 1).
- `yes_buy` and `no_buy` are the cost to buy that side now:
  - Polymarket: the best ask on that outcome's token.
  - Kalshi: `yes_buy` is the YES ask, and `no_buy` is `1 - YES bid`.
- `source` says which venue triggered this message. The other venue's fields
  carry its last known values, or `null` if none has arrived yet.
- `ts` values are Unix timestamps in seconds.

### Behavior notes

- One WebSocket connection per venue covers all candidates.
- Dropped connections reconnect automatically with exponential backoff
  (1s up to 60s).
- Polymarket markets must be binary Yes/No. Anything else exits at startup.
- Kalshi ticker prices are assumed to arrive in cents. If your feed sends
  dollar-denominated fields, adjust the conversion in `run_kalshi`.
- Startup validates every Polymarket slug and Kalshi ticker, and exits with an
  error if one is not found.

## Settings and output

- Edit `settings.py`: broker, sample size, threshold, refresh timing and workers.
- Defaults: `127.0.0.1:9092`, 2,000 events per exchange, top 10 event candidates,
  cosine similarity **>0.9**, three partitions for new topics.
- Results: `prod/data/`; dashboard records: `prod/data/history/`.
- Parquet files contain **at most 1,000 records**; smaller batches save after
  the collection window ends. The dashboard shows the latest comparison per pair.
- Discovery/matching run once. Price refresh and saving continue until stopped.
  Slow fetch cycles can exceed the configured 15-second refresh target.
- `quotes.py` currently uses temporary REST polling, marked in the file for
  replacement with Maanush's WebSocket collector (`market_tracker.py`). Keep
  `compare_quotes()`.
- `market_tracker.py` takes its own command-line arguments and Kalshi
  environment variables (see above); it is not configured through `settings.py`.

## Checks and limits

```bash
python3 -m unittest discover -s prod/tests -p 'test_*.py'
```

A **YES** indicator is a candidate, not confirmed executable arbitrage.
NO prices are inferred; actual fees and settlement equivalence remain unverified.
Exchange buttons open market pages without placing orders or selecting a side.
This is a local setup, not a proven high-frequency trading system.

Future feature: **relational bets**.
