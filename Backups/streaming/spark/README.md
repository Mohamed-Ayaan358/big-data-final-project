# Compare matched Kafka quotes in Spark

This job replays a bounded Kafka topic, joins quotes to a verified contract
mapping, and prints the latest bid and ask from each exchange per match.

From the repo root, use the [mapping exporter](../../initial%20code/contract_matching/README.md)
with real pairs whose settlement rules have been verified. Publish both
exchanges' quotes to a fresh Kafka topic using the
[quote collector](../kafka/README.md).

With Kafka running and Spark 4.2.0, Scala 2.13, and Java 21 installed, run:

```sh
spark-submit --master 'local[2]' \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \
  Backups/streaming/spark/compare_quotes.py --topic YOUR_TOPIC --mapping mapping.json
```

Pass `--broker` if Kafka uses an address other than `127.0.0.1:9092`.
The job keeps the matched rows in memory. Continuous comparison, quote
freshness checks, and the dashboard are planned.
