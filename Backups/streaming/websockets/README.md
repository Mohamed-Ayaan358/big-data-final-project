# Market Tracker

Streams live Yes/No buy prices from Polymarket and Kalshi into a single Kafka topic. One process tracks many candidates (or outcomes) of the same event. Each candidate gets its own partition, assigned automatically in the order given.

## Requirements

- Python 3.9+
- A reachable Kafka broker (default `localhost:9092`)

```
pip install confluent-kafka requests "websockets>=14" cryptography
```

| Package | Why |
|---|---|
| `confluent-kafka` | Producer and admin client (topic and partition creation) |
| `requests` | REST lookups for market discovery |
| `websockets` (>= 14) | Live price feeds. Version 14+ is needed for the `additional_headers` argument |
| `cryptography` | Signing Kalshi websocket auth headers. Only used when Kalshi is enabled |

## Usage

```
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

The three lists must be the same length and in the same order. Names must be unique.

### Example

```
python market_tracker.py pres2028 \
  "slug-vance,slug-newsom,slug-aoc" \
  "KXPRES-28-JV,KXPRES-28-GN,KXPRES-28-AOC" \
  "Vance,Newsom,AOC"
```

This publishes to `pres2028` with Vance on partition 0, Newsom on partition 1 and AOC on partition 2.

Keep the order stable between runs if downstream consumers rely on partition numbers. The topic is expanded if it has fewer partitions than candidates, but it is never shrunk.

### Skipping Kalshi

- Put `-` (or `none`) in the Kalshi list for any candidate with no Kalshi market. They still get Polymarket data, and their Kalshi fields stay `null`.
- Pass a lone `none` to skip Kalshi for everyone.
- If the credentials below are still the placeholder values, Kalshi is disabled for the whole run.

```
python market_tracker.py pres2028 \
  "slug-vance,slug-newsom,slug-aoc" \
  "KXPRES-28-JV,-,-" \
  "Vance,Newsom,AOC"
```

## Kalshi credentials

Set these environment variables (never put the key or its path in the source):

- `KALSHI_KEY_ID`: your API key ID
- `KALSHI_PRIVATE_KEY_PATH`: path to your RSA private key (default `kalshi_private.pem`)

For example, in PowerShell: `$env:KALSHI_KEY_ID = "..."`. Leaving `KALSHI_KEY_ID` unset runs the tracker with Kalshi disabled.

## Message format

Each message is keyed by the candidate name, sent to that candidate's partition, and published whenever a price changes:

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
- `source` says which venue triggered this message. The other venue's fields carry its last known values, or `null` if none has arrived yet.
- `ts` values are Unix timestamps in seconds.

## Behavior notes

- One websocket connection per venue covers all candidates.
- Dropped connections reconnect automatically with exponential backoff (1s up to 60s).
- Polymarket markets must be binary Yes/No. Anything else exits at startup.
- Kalshi ticker prices are assumed to arrive in cents. If your feed sends dollar-denominated fields, adjust the conversion in `run_kalshi`.
- Startup validates every Polymarket slug and Kalshi ticker, and exits with an error if one is not found.
