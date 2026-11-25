# Dashboard

React frontend in `web/`, connected to the production backend in `prod/`.

From the repository root:

```bash
python3 -m pip install -r prod/requirements.txt
(cd dashboard/web && npm ci && npm run build)
python3 dashboard/server.py
```

Open **http://localhost:8050/app**. Choose a section, **Refresh contracts**, then **Start live updates** for prices.
**Stop live updates** stops price workers; discovery remains independent.
Kafka must already be running. **Run details** shows the pipeline log.
**Find sections** updates the shared section list. **Refresh contracts** finds and saves
pairs even when prices are stopped. Running WebSockets subscribe to new pairs automatically.
Discovery never runs `quotes.py`; that script fetches initial prices when live updates start.
**Matched contracts** shows saved discovery results immediately, labelled **Awaiting prices** until comparisons arrive.

Events and matches come from `prod/data/events/published/` and `prod/data/markets/published/`.
Quotes and comparisons come from `prod/data/latest/*.parquet`. These files update
existing rows by contract/pair ID instead of appending full snapshots. Old history
and Spark backups are only a compatibility fallback before current-data mode exists;
once it starts, even an empty current dataset cannot resurrect old prices.
The default live feed also filters out old replayed messages and inactive match IDs.
Unchanged streamed prices stay current while both sockets are healthy and each outcome has a valid book.
Disconnected streams, missing books or health confirmations older than 45 seconds go grey.
Untracked REST snapshots still expire after 120 seconds.

WebSocket tracking starts automatically with the pipeline. The dashboard listens to
`market-ticks` by default. To preview a different tracker topic:

```bash
python3 dashboard/server.py --kafka-broker localhost:9092 --live-topic YOUR_TOPIC
```

This accepts the existing tracker message format. `prod/quotes.py` fetches startup prices once;
`prod/market_tracker.py` supplies live books through Kafka to `prod/live_quotes.py` for Spark comparisons.
To inspect another data directory, pass `--data-dir PATH`; pipeline controls are disabled there.
For frontend development: `cd dashboard/web && npm run dev` (API proxy: port 8050).

```bash
python3 -m unittest discover -s dashboard -p test_server.py
```

Trade links open exchange pages. No orders are placed. A candidate is not confirmed executable arbitrage.
