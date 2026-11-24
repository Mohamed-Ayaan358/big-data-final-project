# Contracts → Kafka → quotes

Run from the repository root with Python 3.11, compatible Java/Spark, and a
running Kafka broker. Install the dependencies once:

```bash
python3 -m pip install -r Backups/Cleanup/requirements.txt
```

PySpark starts Spark inside Python; run these commands with `python3`, not
`spark-submit`. Run the contract command first, then the quote command.
Replace `localhost:9092` with your running broker address.

Choose an existing event key from `Backups/initial code/contract_matching/discovery/sections.json`:

```bash
python3 Backups/Cleanup/contracts.py --event-key YOUR_SHARED_EVENT_KEY --broker localhost:9092
python3 Backups/Cleanup/quotes.py --broker localhost:9092
```

```text
Shared event
  -> contracts.py: fetch contracts + Spark embedding comparison
  -> Kafka topic: matched-contracts (best pairs scoring above 0.9)
  -> quotes.py: consume pairs -> fetch prices from both APIs
       -> Spark comparisons -> Backups/Cleanup/data/latest-quotes/
       -> Kafka topic: contract-quotes
            -> kafka_quotes.py -> Backups/Cleanup/data/kafka-quotes.jsonl
```

`contracts.py` also saves `Backups/Cleanup/data/quote_matches.parquet` as a backup.
`quotes.py` gets its pairs from Kafka, not that file. Each invocation processes
one event batch, including an empty selection, then exits. It waits up to 30
seconds for a batch. Start it again to process the next batch.

The `cleanup-quote-fetcher` consumer group resumes after successful processing.
Failed processing leaves the batch uncommitted for retry; retries may duplicate
quote output. Use `--group another-name` to replay retained batches from the
beginning. Without that option, an already processed batch is not fetched again.
Per-run Parquet output overwrites `latest-quotes`; Kafka retains quote history
according to the broker retention settings. Request errors are recorded in the
quote results, not automatically retried indefinitely.

Create `matched-contracts` and `contract-quotes` on your broker if automatic topic
creation is disabled. Match messages use the event key; quote messages use
`exchange:contract_id:YES`. One event's selection is sent as one message, limited
to 900 KB. Partition configuration remains separate team work.

Optional quote-history consumer:

```bash
python3 Backups/Cleanup/kafka_quotes.py --broker localhost:9092
```

This appends JSON Lines and exits after 15 idle seconds. Kafka delivery waits for
acknowledgements. Offsets are committed after successful processing/output.

These are REST snapshots, not continuous WebSocket feeds. Spark still compares
prices inside `quotes.py`; it does not consume the quote topic yet. The original
notebooks remain unchanged. Similarity does not verify settlement equivalence;
NO asks are inferred from YES bids and spreads exclude actual fees. No orders
are submitted. Event discovery, WebSockets and partitioning remain separate team work.

## Real terminal test

Tested with the existing `us-president-2028-general` key and Polymarket's
“Presidential Election Winner 2028” event. The run fetched 53 Kalshi and 128
Polymarket contracts, scored 6,784 combinations, sent 36 candidate pairs through
Kafka, and fetched and consumed 72 quote records with zero API errors.
Similarity above 0.9 is not settlement verification.

To repeat using the same event and the local test broker port:

```bash
python3 Backups/Cleanup/contracts.py --event-key us-president-2028-general --broker 127.0.0.1:19092
python3 Backups/Cleanup/quotes.py --broker 127.0.0.1:19092
python3 Backups/Cleanup/kafka_quotes.py --broker 127.0.0.1:19092
```

Start your broker first. The original test used isolated topic names; these
commands use the default topics shown in the diagram. Check terminal delivery
acknowledgements, then `Backups/Cleanup/data/latest-quotes/quotes.parquet`,
`Backups/Cleanup/data/latest-quotes/comparisons.parquet`, and
`Backups/Cleanup/data/kafka-quotes.jsonl`. Parquet outputs are directories of part files.
Generated data and local terminal logs are excluded from Git.
