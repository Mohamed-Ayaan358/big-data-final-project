# Big Data Final Project

Find candidate matches between Kalshi and Polymarket, fetch their current YES
quotes, and screen both YES/NO trade directions for potential arbitrage. The
production workflow runs as three Spark batch jobs with Kafka passing results
between stages.

```text
Kalshi and Polymarket event APIs
    → prod/events.py → Kafka: matched-events
    → prod/markets.py → Kafka: matched-markets
    → prod/quotes.py → quote comparisons and candidate spreads in the terminal
```

## Setup

To run everything in Docker with no host installs, see [infra/README.md](infra/README.md).

- Use a Python environment with PySpark and `sentence-transformers`, and a Java
  installation compatible with Spark. Activate the project's `.venv` if you
  already have it.
- Start a Kafka broker at `localhost:9092`. Make sure the `matched-events` and
  `matched-markets` topics exist if automatic topic creation is disabled.
- The scripts request the Spark Kafka connector
  `org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0`. Use a matching Spark
  version, or update the connector version in all three scripts to match your
  Spark and Scala versions.
- The first run may need network access to resolve the Kafka connector and
  download the `sentence-transformers/all-MiniLM-L6-v2` model. The jobs use
  public exchange endpoints.

## Run the pipeline

From the repository root, run these in order and let each stage finish before
starting the next.

```bash
python3 prod/events.py
python3 prod/markets.py
(cd prod && python3 quotes.py)
```

The last command runs `python3 quotes.py` inside `prod/`. From the repository
root, `python3 prod/quotes.py` runs the same script.

## Dashboard

A local, read-only [dashboard](dashboard/README.md) (React + Vite + Tailwind, served by a
stdlib Python server) shows the pipeline's results in a browser: a landing page at `/` and
the live spread board at `/app`. It reads `prod/data/` and never calls an exchange.

![Live board on real Kalshi and Polymarket prices](dashboard/screenshots/live-board.png)

```bash
cd dashboard/web && npm ci && npm run build && cd ../..
python -m pip install -r dashboard/requirements.txt
python dashboard/server.py            # http://localhost:8050
```

Add `--kafka-broker localhost:9092 --live-topic <topic>` to also show live prices
from [market_tracker.py](streaming/websockets/market_tracker.py). To run the whole
pipeline in Docker, see [infra/README.md](infra/README.md).

## What each stage does

### 1. Discover matching events

[events.py](prod/events.py) defaults to `SECTION = "Sports"` and a target of
2,000 open events per exchange. It resolves the Kalshi category to series
tickers and sends the corresponding tag slug to Polymarket. It balances the
sample sizes, embeds event titles and subtitles, then scores every Kalshi–
Polymarket event pair with cosine similarity. It prints and publishes the top
10 candidates to `matched-events`. Set `SECTION = "Politics"` to try Politics,
or `SECTION = None` to scan across sections.

### 2. Match markets within one event pair

[markets.py](prod/markets.py) reads `matched-events` from the earliest
available offsets and selects the first record ordered by partition and offset.
It fetches active binary markets for that event pair, embeds each event title,
market question, and YES label, and ranks Polymarket candidates for each
Kalshi contract by cosine similarity.

By default, the script keeps the top-ranked candidate per Kalshi contract,
then publishes it to `matched-markets` if its similarity is strictly above
`0.8` and the normalized YES labels match. For Polymarket, the script uses
`groupItemTitle` as matching text and maps `outcomes` to `clobTokenIds` to
preserve the separate YES and NO token IDs.

### 3. Compare quotes in both directions

[quotes.py](prod/quotes.py) reads `matched-markets` from the earliest
available offsets and keeps pairs with similarity strictly above `0.9`. It
fetches each unique YES quote once, using the Kalshi market ticker or
Polymarket YES token ID, and compares both ways to buy YES on one exchange
and NO on the other.

The implied NO ask is `1 − YES bid`. The gross spread per pair is
`1 − (YES ask + implied NO ask)`. A candidate requires a positive spread
after the configured cost buffer, available size on both legs, and recent
snapshots. The terminal output shows quote failures, directional comparisons,
and potential opportunities. Settlement rules and actual fees still need
review before a candidate can be treated as executable.

## Reruns

Both Kafka readers start from the earliest available offsets. On a reused
topic, `markets.py` can pick an older event pair and `quotes.py` can read
older market matches. Use fresh topics with consistent names across all three
scripts when you want an isolated run. If the quote stage reports no matches,
check whether the market stage published any pairs above the stricter
`0.9` quote threshold.

The [exploratory notebooks](exploratory%20analysis/) contain earlier versions
of the event, market, and quote analyses.
