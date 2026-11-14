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
