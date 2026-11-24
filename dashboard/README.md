# Dashboard

React frontend in `web/`, connected to the production backend in `prod/`.

From the repository root:

```bash
python3 -m pip install -r prod/requirements.txt
(cd dashboard/web && npm ci && npm run build)
python3 dashboard/server.py
```

Open **http://localhost:8050/app**. Choose a section and use **Start live updates** / **Stop live updates**.
Kafka must already be running. **Run details** shows the pipeline log.

Events and matches come from `prod/data/events/published/` and `prod/data/markets/published/`.
Quotes and comparisons come from Kafka's `prod/data/history/*.parquet` backups.
Older Spark snapshot directories are a fallback when no archive records exist.
New files are cached; the display keeps the latest record for each quote or comparison direction.
Results older than 120 seconds, including fetch age, stop qualifying as candidates.

Optional WebSocket tracker preview:

```bash
python3 dashboard/server.py --kafka-broker localhost:9092 --live-topic YOUR_TOPIC
```

This accepts the existing tracker message format. Pipeline comparisons continue to use `prod/quotes.py`.
To inspect another data directory, pass `--data-dir PATH`; pipeline controls are disabled there.
For frontend development: `cd dashboard/web && npm run dev` (API proxy: port 8050).

```bash
python3 -m unittest discover -s dashboard -p test_server.py
```

Trade links open exchange pages. No orders are placed. A candidate is not confirmed executable arbitrage.
