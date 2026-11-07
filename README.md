# Prediction Market Streaming

A course project exploring price discrepancies between equivalent Kalshi and
Polymarket contracts.

The initial Kafka demo publishes two synthetic quotes and verifies that a fresh
consumer can replay both. Each run creates its own topic so earlier runs cannot
affect the result.

## Run the Kafka demo

Start a local Kafka broker with topic creation enabled. Then run:

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python demo.py --broker 127.0.0.1:9092
```

## Planned integration

- Live pipeline — exchange WebSockets → Python adapters → Kafka → Spark
  Structured Streaming → Streamlit.
- Contract matching — Spark joins quotes to a shared mapping of equivalent
  contracts and compares quotes close in time.
- Historical pipeline — exchange APIs → Parquet → Spark analysis.
