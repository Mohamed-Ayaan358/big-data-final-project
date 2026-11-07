# Contract matching

Kafka carries the quotes. This folder holds the reviews that determine which
contracts can be compared across exchanges.

The sample review file uses fictional contracts. One pair covers the same
outcome and settlement rules. The other looks similar but excludes extra time
and penalties, so it is rejected.

From the repository root, run:

```sh
python3 contract_matching/export_mapping.py contract_matching/reviewed_pairs.json
```

The output has two rows for the verified pair. Each row has an exchange,
contract ID, and outcome, and both share one match ID. A downstream Spark job
can join quotes to this mapping on those three fields.

This first version uses manually reviewed YES pairs. When reviewing real
contracts, record both rule links and check the event, outcome, cutoff,
resolution source, and exceptions before marking a pair verified.
