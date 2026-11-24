# Running the pipeline in Docker

Needs only Docker. Kafka and the pipeline (Python 3.11, Java 17, PySpark 4.0.1; 4.2.0 crashes in events.py) run in containers;
the pipeline shares Kafka's network, so the scripts' `localhost:9092` works unchanged.
Kafka is published on `127.0.0.1:9092` only. No API keys are needed (public endpoints only).

```bash
docker compose up -d kafka
docker compose build pipeline

# stages, in order (first run downloads the Kafka connector and the embedding model)
docker compose run --rm pipeline python prod/events.py
docker compose run --rm pipeline python prod/markets.py
docker compose run --rm pipeline python prod/quotes.py

# live tracker (Polymarket only; Kalshi live needs a key, so pass "none")
docker compose run -d --name tracker pipeline python streaming/websockets/market_tracker.py \
  live-prices "slug-a,slug-b" "none,none" "A,B"

# dashboard on the host, reading prod/data and the live topic
python -m pip install -r dashboard/requirements.txt confluent-kafka
python dashboard/server.py --kafka-broker localhost:9092 --live-topic live-prices --port 8060
```

Stop: `docker rm -f tracker; docker compose down` (add `-v` to also drop the model/connector caches).
