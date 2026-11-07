# Big Data Final Project

This project studies price discrepancies between equivalent Kalshi and
Polymarket contracts using historical data and live market quotes.

## Project architecture

| Component | Scope | Status |
| --- | --- | --- |
| Historical ingestion | Collect and normalize exchange API data and store it in Parquet | Planned |
| Contract matching | Map equivalent exchange contracts and outcomes to shared IDs | Planned |
| Historical analysis | Use Spark to align quotes and analyze price discrepancies | Planned |
| Live streaming | Collect WebSocket quotes, publish to Kafka, and process with Spark Structured Streaming | Python-to-Kafka demo tested with synthetic quotes |
| Dashboard | Show potential arbitrage opportunities and analytical findings in Streamlit | Planned |

The historical and live pipelines will share the contract mapping. In the live
pipeline, Spark will use that mapping to compare quotes close in time before
applying fee and liquidity filters.

## Run the Kafka demo

With a local Kafka broker running, open [streaming/kafka](streaming/kafka) and run:

```sh
cd streaming/kafka
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python demo.py --broker 127.0.0.1:9092
```

Each run creates a fresh topic, publishes two synthetic quotes, and checks that
a new consumer can replay both.
