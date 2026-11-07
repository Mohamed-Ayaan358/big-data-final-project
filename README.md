# Big Data Final Project

This project studies price discrepancies between equivalent Kalshi and
Polymarket contracts using historical data and live market quotes.

## What's working now

The Python demo sends two sample quotes to Kafka, one from each exchange.
A second Python client reads both back and checks that they match. This is
the Phase 2 Kafka milestone in the project brief.

## How the full project fits together

- **Historical analysis.** Pull past market data from the exchange APIs, save
  it in Parquet, and use Spark to align quotes and analyze price differences.
- **Contract matching.** Build a table that links equivalent Kalshi and
  Polymarket contracts. Both pipelines will use this table.
- **Live analysis.** Python will send live exchange quotes to Kafka. Spark
  Structured Streaming will read them, look up their contract matches, and
  compare recent quotes. Streamlit will display the results.

The next step is to have Spark read the same sample quotes from Kafka. The
live feeds, matching, historical analysis, and dashboard are planned work.

## Run the Kafka demo

Start a local Kafka broker, then run these commands from the repo root.

```sh
cd streaming/kafka
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python demo.py --broker 127.0.0.1:9092
```

Each run creates a fresh topic, publishes two synthetic quotes, and checks that
a new consumer can replay both.

## Fetch a real quote

From the repo root, use a Kalshi ticker or a Polymarket outcome token ID.

```sh
python streaming/kafka/api_quote.py kalshi YOUR_TICKER --outcome YES
python streaming/kafka/api_quote.py polymarket YOUR_YES_TOKEN_ID --outcome YES
```

For Polymarket, use the token ID for the outcome you pass. The order book
identifies the token, so the script relies on you to supply its outcome label.

The script fetches one REST snapshot and prints it in the same JSON format as
the Kafka demo. To publish it, create a Kafka topic named `market-quotes` and
add `--broker 127.0.0.1:9092` to either command. An empty side of the book is
represented by a null price. The Kalshi market snapshot has a null exchange
timestamp because its market update time does not establish quote freshness.
