# Big Data Final Project

Compare prices for equivalent Kalshi and Polymarket contracts using historical
data and live quotes.

The live workflow starts with the Kalshi and Polymarket REST APIs. We use
them to discover active political contracts and collect their settlement rules.
Once a pair is verified, the planned WebSocket feeds will send its price
updates through Kafka to Spark for comparison.

Older, settled contracts give us a benchmark for matching. We can label
equivalent pairs and near misses from past elections, then check how well
Spark ranks them before applying the same approach to active listings.

## Architecture

The diagram shows the planned workflow. See the project status below for
what we have tested.

```text
Kalshi + Polymarket REST APIs
  |
  +-- Active listings + settlement rules --> Metadata Parquet
  |                                              |
  |                                              v
  |                                   Spark ranks similar contracts
  |                                              |
  |                                              v
  |                                     Review settlement rules
  |                                       |                 |
  |                                       v                 v
  |                                Approved pairs     Rejected pairs
  |                                with match_id      with reasons
  |                                       |
  |                                       v
  |                                Subscribe to their quotes
  |                                       |
  |                                       v
  |                      WebSockets --> Python --> Kafka
  |                                                |
  |                                                v
  |                 Approved mapping --> Spark compares fresh quotes
  |                                                |
  |                                                v
  |                                   Dashboard + saved quote history
  |
  +-- Settled listings --> Labeled pairs + near misses --> Evaluate matching
  |
  +-- Historical trades --> Trade Parquet
                             |
                             v
           Approved mapping + Spark batch --> Historical price divergence
```

The mapping gives a verified Kalshi contract and its Polymarket counterpart
the same `match_id`. In the Spark demo, each quote looks up its mapping row by
`(exchange, contract_id, outcome)`. Then Spark compares quotes that share a
`match_id`.

## Real API example

We fetched YES quotes for Oklahoma City to win the 2026–27 NBA championship
from both exchanges on November 10, 2026 at 5:28 p.m. ET. The adapter recorded
the snapshots 52 milliseconds apart.

| Exchange | Best bid | Best ask |
| --- | ---: | ---: |
| Kalshi | 14¢ | 15¢ |
| Polymarket | 15¢ | 16¢ |

**Review result: rejected.** Polymarket resolves to `Other` if no champion
is declared by June 30, 2027 at 11:59 p.m. ET. Kalshi lists a fallback close
in July 2029. The mapping exporter returned zero approved rows for this pair,
which kept it out of the Spark comparison.

[Kalshi market rules](https://kalshi.com/markets/kxnba/pro-basketball-champion?op_market_ticker=KXNBA-27-OKC) ·
[Polymarket market rules](https://polymarket.com/event/nba-2027-champion/will-oklahoma-city-thunder-win-the-2027-nba-finals)

## Historical trades

Historical trades let us study how prices moved before live collection began.
For each approved pair, collect completed trades where available and save the
contract and outcome IDs, trade ID, UTC timestamp, price, and size in Parquet.
Preserve the source and date coverage for each exchange.

Spark joins both exchanges' trades to the verified mapping. For each pair, use
the latest trade from each exchange as of the same time and require both to
fall within a defined freshness window. Leave gaps when either exchange has
no recent trade. Report the size and frequency of price differences alongside
the number of intervals with usable data.

A trade price records a completed transaction. Estimating an executable
arbitrage opportunity requires contemporaneous bids and asks, available size,
and fees. The live pipeline is designed to collect those quotes.

## Potential feature: Related contracts

Identify contracts whose outcomes may be related. For example, pair a market
on whether inflation falls below a threshold with one on whether the Federal
Reserve cuts its policy rate at its next meeting.

Use historical prices and settlement results to compare taking either position
alone with taking both. For each strategy, calculate the combined payout and
cost under all four outcomes, including cases where only one contract pays.
Across multiple comparable events, estimate how often each outcome occurred.
Where quote and size data are available, account for fees and liquidity to
test whether combining the positions improves the return or reduces risk.

## Project status

| Component | Status |
| --- | --- |
| [Kafka ingestion](streaming/kafka/README.md) | Tested synthetic replay and one-shot REST snapshots from both exchanges |
| [Quote sample](streaming/kafka/examples/combined-market-quotes.json) | 20 snapshots replayed from Kafka |
| [Contract matching](contract_matching/README.md) | Demo exports manually reviewed fictional pairs |
| [Spark comparison](streaming/spark/README.md) | Bounded Kafka replay and verified-pair comparison |
| Political listings, Spark candidate matching, and historical trade analysis | Planned |
| Continuous WebSocket feeds and dashboard | Planned |

## Quick start

See the [Kafka guide](streaming/kafka/README.md) to run the replay demo or
publish a quote from either exchange.
