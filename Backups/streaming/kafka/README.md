# Kafka quote ingestion

## Run the Kafka demo

Start a local Kafka broker, then run these commands from the repo root.

```sh
cd Backups/streaming/kafka
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python replay_market_quotes.py --broker 127.0.0.1:9092
```

Each run creates a fresh topic, publishes two synthetic quotes, and checks that
a new consumer can replay both.

## Fetch a real quote

From the repo root, use a Kalshi ticker or a Polymarket outcome token ID.

```sh
python Backups/streaming/kafka/fetch_contract_quote.py kalshi YOUR_TICKER --outcome YES
python Backups/streaming/kafka/fetch_contract_quote.py polymarket YOUR_YES_TOKEN_ID --outcome YES
```

For Polymarket, use the token ID for the outcome you pass. The order book
identifies the token, so the script relies on you to supply its outcome label.

The script fetches one REST snapshot and prints it in the same JSON format as
the Kafka demo. To publish it, create a Kafka topic named `market-quotes` and
add `--broker 127.0.0.1:9092` to either command. An empty side of the book is
represented by a null price. The Kalshi market snapshot has a null exchange
timestamp because its market update time does not establish quote freshness.
