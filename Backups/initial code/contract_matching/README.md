# Contract matching

This folder holds the reviews that determine which contracts can be compared
across exchanges. Historical trades in Parquet and live quotes from Kafka use
the same verified mapping.

Supply a JSON file with reviewed real pairs. Each pair needs `match_id`,
`kalshi_ticker`, `polymarket_token_id`, and `status`. The exporter includes
pairs marked `verified`.

```sh
python3 "Backups/initial code/contract_matching/export_mapping.py" /path/to/reviewed-pairs.json > mapping.json
```

Each verified pair produces two rows with the same match ID. Spark can join
historical trades and live quotes on exchange, contract ID, and outcome.
Use the outcome each price represents.

This first version uses manually reviewed YES pairs. When reviewing real
contracts, record both rule links and check the event, outcome, cutoff,
resolution source, and exceptions before marking a pair verified.
