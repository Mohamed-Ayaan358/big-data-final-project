# Big Data Final Project

Compare prices for equivalent Kalshi and Polymarket contracts using historical
data and live quotes.

## Architecture

```text
Contract setup
  Kalshi + Polymarket market rules --> Review --> Verified contract mapping

Historical analysis
  Kalshi + Polymarket REST APIs --> Python --> Parquet
  Parquet + verified contract mapping --> Spark batch --> Historical results

Live analysis
  Kalshi + Polymarket WebSockets --> Python --> Kafka
  Kafka + verified contract mapping --> Spark Streaming --> Streamlit
```

An arrow shows where data goes next. On the Spark lines, the plus sign shows
the two inputs Spark uses together.

The mapping gives a verified Kalshi contract and its Polymarket counterpart
the same `match_id`. In the planned Spark join, each quote looks up its mapping row by
`(exchange, contract_id, outcome)`. Then Spark compares quotes that share a
`match_id`.

For example, the fictional review demo exports these two mapping rows.

| Exchange | Contract ID | Outcome | Match ID |
| --- | --- | --- | --- |
| Kalshi | `DEMO-CITY-FC` | YES | `demo-city-fc-final` |
| Polymarket | `DEMO-CITY-FC-YES` | YES | `demo-city-fc-final` |

The tested live-ingestion step uses one-shot REST snapshots. The WebSocket
feeds and Spark joins are planned.

## Project status

| Component | Status |
| --- | --- |
| [Kafka ingestion](streaming/kafka/README.md) | Tested synthetic replay and one-shot REST snapshots from both exchanges |
| [Quote sample](streaming/kafka/examples/combined-market-quotes.json) | 20 snapshots replayed from Kafka |
| [Contract matching](contract_matching/README.md) | Demo exports manually reviewed fictional pairs |
| Spark, WebSocket feeds, and dashboard | Planned |

## Quick start

See the [Kafka guide](streaming/kafka/README.md) to run the replay demo or
publish a quote from either exchange.
