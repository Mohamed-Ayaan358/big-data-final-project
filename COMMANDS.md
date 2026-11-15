```bash
python3 -m pip install -r streaming/kafka/requirements.txt numpy

python3 contract_matching/discovery/discover_events.py \
  --output sections-discovered.json --report event-candidates.json

python3 contract_matching/discovery/discover_events.py \
  --from-sections sections-discovered.json \
  --output sections-replay.json --report event-replay.json

topic=$(python3 contract_matching/discovery/publish_contract_listings.py \
  --event-key us-president-2028-general | tail -n 1)

spark-submit --master 'local[2]' \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \
  contract_matching/discovery/rank_contract_pairs.py \
  --topic "$topic" --same-outcome --output contract-candidates.json
```

## Rank the same Kafka listings with embeddings

Activate `.venv` first and keep Kafka running. Generate `topic` with the
publisher command above in the same terminal. Install the model library once:

```bash
python3 -m pip install sentence-transformers

spark_version=$(python3 -c 'import pyspark; print(pyspark.__version__)')
spark-submit --master 'local[2]' \
  --packages "org.apache.spark:spark-sql-kafka-0-10_2.13:$spark_version" \
  contract_matching/discovery/rank_embedding_pairs.py \
  --topic "$topic" --same-outcome --top 1000 \
  --output embedding-candidates.json
```

Use the Spark installation in the activated environment. The connector above
assumes Scala 2.13 and uses the installed PySpark version.

`--top` limits candidates overall, sorted by embedding cosine similarity.
`--same-outcome` requires matching normalized outcome labels within the same
shared event (including configured aliases). Candidates remain `needs_review`.
The model is downloaded on first use. Input listings and generated embeddings
are held on the driver; Spark handles pair joins, scoring, and ranking.

Saved snapshots remain supported without Kafka or the Kafka connector:

```bash
spark-submit --master 'local[2]' \
  contract_matching/discovery/rank_embedding_pairs.py \
  --contracts contracts.json --event-report event-candidates.json \
  --top-k 5 --output embedding-candidates.json
```

`--top-k` limits counterparts per Kalshi contract. If neither limit is supplied,
Kafka mode defaults to 10 overall and snapshot mode defaults to five per contract.

## Fetch live prices for ranked pairs

Activate `.venv` first. This step reads the candidates written by the ranking
step above, fetches the current Kalshi and Polymarket prices for each pair from
the listings' `source_url`, and lists them side by side. Install the HTTP
library once:

```bash
python3 -m pip install requests

spark-submit --master 'local[2]' \
  contract_matching/discovery/combine_contract_prices.py \
  --candidates embedding-candidates.json \
  --output priced-pairs.json
```

The pricing step does not read Kafka, so it needs no `--packages` flag. It can
be rerun on a saved ranking file without recomputing the embeddings.

`--candidates` accepts a file path or the JSON text itself
(`--candidates "$(cat embedding-candidates.json)"`). Operating systems limit the
size of a single command-line argument, so passing the JSON text works only for
small candidate lists; use the file path for a full run. Reading from stdin
(`--candidates -`) is also supported, but `spark-submit` may not forward stdin to
the Python script, so it is not recommended.

Each Kalshi and Polymarket `source_url` is fetched once, in parallel.
`--partitions` (default 4) sets the number of Spark tasks and `--workers`
(default 8) the threads per task, so roughly `partitions x workers` requests
run at once. Lower `--workers` if the APIs return HTTP 429; the script already
retries those with backoff. `--timeout` and `--retries` control per-request
behavior. `--url-field` names the contract field that holds the URL
(default `source_url`).

Prices come from Kalshi's `yes_ask_dollars` and `no_ask_dollars`, and from
Polymarket's `outcomes` and `outcomePrices`, which the Polymarket API returns
as JSON-encoded strings. Polymarket's prices are last/mid prices, not
order-book asks, so they may differ from what is executable.

Each pair in `priced-pairs.json` keeps the ranking fields (`event_key`, `rank`,
`embedding_similarity`) plus one block per exchange with `contract_id`,
`market_id`, `title`, `yes_ask`, `no_ask`, `is_open`, `url`, and `error`. Pairs
are sorted by embedding similarity. A failed fetch leaves the prices null and
records the reason in `error` instead of stopping the run. `is_open` is false
for closed or inactive markets. No arbitrage or profit calculation is done
here.