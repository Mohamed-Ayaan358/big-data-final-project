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
           quotes.py
               ↓
     Kafka (helpers/kafka.py)
               ↓
      kafka.py → Parquet → dashboard/server.py → React frontend
```

## Run

Requires Python 3.11, compatible Java and a running Kafka broker.
From the repository root:

```bash
python3 -m pip install -r prod/requirements.txt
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

## Settings and output

- Edit `settings.py`: broker, sample size, threshold, refresh timing and workers.
- Defaults: `127.0.0.1:9092`, 2,000 events per exchange, top 10 event candidates,
  cosine similarity **>0.9**, three partitions for new topics.
- Results: `prod/data/`; dashboard records: `prod/data/history/`.
- Parquet files contain **at most 1,000 records**; smaller batches save after
  the collection window ends. The dashboard shows the latest comparison per pair.
- Discovery/matching run once. Price refresh and saving continue until stopped.
  Slow fetch cycles can exceed the configured 15-second refresh target.
- Temporary REST polling is marked in `quotes.py` for replacement with
  Maanush's WebSocket collector. Keep `compare_quotes()`.

## Checks and limits

```bash
python3 -m unittest discover -s prod/tests -p 'test_*.py'
```

A **YES** indicator is a candidate, not confirmed executable arbitrage.
NO prices are inferred; actual fees and settlement equivalence remain unverified.
Exchange buttons open market pages without placing orders or selecting a side.
This is a local setup, not a proven high-frequency trading system.

Future feature: **relational bets**.
