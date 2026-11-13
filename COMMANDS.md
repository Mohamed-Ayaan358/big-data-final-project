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
