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
