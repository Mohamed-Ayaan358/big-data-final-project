# Big Data Final Project

Compare real Kalshi and Polymarket contracts and screen their prices for potential arbitrage.

**Backend:** `prod/` — event discovery, Spark matching, Kafka and Parquet backups.

**Frontend:** `dashboard/web/` — React dashboard served by `dashboard/server.py`.

```text
Event APIs    -> prod/events.py
                       | Kafka: matched-events
Contract APIs -> prod/markets.py
                       | Kafka: matched-markets
Price APIs    -> prod/quotes.py
                       | Kafka: quote-updates
                prod/kafka.py -> Parquet -> dashboard/server.py -> React
```

## Run

Requires Python 3.11, compatible Java, Node.js and a running Kafka broker at `127.0.0.1:9092`.
Run from the repository root:

```bash
python3 -m pip install -r prod/requirements.txt
(cd dashboard/web && npm ci && npm run build)
python3 dashboard/server.py
```

Open **http://localhost:8050/app**, choose a section and click **Start live updates**.
**Stop live updates** stops the workers. **Run details** shows progress and errors.
The dashboard does not start Kafka.

*The stage descriptions below preserve the earlier wording verbatim. See [pipeline instructions](prod/README.md) for current settings and commands.*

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

## Data and checks

- Results: `prod/data/`; Kafka backups: `prod/data/history/`.
- The dashboard loads new Parquet records and keeps the latest comparison for each trade direction.
- A YES indicator means a potential candidate. Fees, liquidity and settlement rules still need consideration; no orders are placed.
- Earlier implementations and notebooks: [Backups/](Backups/).

```bash
python3 -m unittest discover -s prod/tests -p 'test_*.py'
python3 -m unittest discover -s dashboard -p test_server.py
```

[Pipeline commands and settings](prod/README.md) · [Dashboard options](dashboard/README.md) · [Docker setup](infra/README.md)

Future feature: relational bets between related events.
