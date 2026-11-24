#!/usr/bin/env bash
# Fetch fresh listings, then rank the Kafka snapshot from this run.
set -euo pipefail

broker="${BROKER:-127.0.0.1:9092}"
minimum="${MIN_SIMILARITY:-0.60}"
output="${1:-contract-candidates.json}"

topic=$(python3 "Backups/initial code/contract_matching/discovery/publish_contract_listings.py" --broker "$broker" | tail -n 1)
spark-submit --master 'local[2]' \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \
  "Backups/initial code/contract_matching/discovery/rank_contract_pairs.py" \
  --broker "$broker" --topic "$topic" --min-similarity "$minimum" --output "$output"
