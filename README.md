# Big Data Final Project

Compare prices for equivalent Kalshi and Polymarket contracts using historical
data and live quotes.

## Architecture

Planned workflow. See project status below for what runs today.

```text
Kalshi + Polymarket APIs
  |
  +-- Settled listings --> Label pairs and near misses ------------------+
  |                                                                     |
  +-- Active listings --> Sections ------------> Parquet snapshots     |
  |                              |                                      |
  |                              v                                      |
  |                   Search Gamma for Kalshi events                       |
  |                              |                                      |
  |                              v                                      |
  |                   Fetch contracts for shared events                  |
  |                              |                                      |
  |                              v                                      |
  |                   Kafka --> Contracts dataset (event_key)           |
  |                              |                                      |
  |                              v                                      |
  |                   Spark compares outcomes within each event        |
  |                              |                                      |
  |                              v                                      v
  |                   TF-IDF ranks pairs ----------------------> Evaluate matching
  |                              |
  |                              v
  |                   Settlement checks
  |                              |
  |                              v
  |                   Approved mapping (match_id)
  |                      |         |             |
  |                      |         |             +--> Subscribe to live prices
  |                      |         |                          |
  |                      |         |                          v
  |                      |         |                    WebSockets --> Kafka
  |                      |         |                                      |
  |                      |         +----------------------------------+   |
  |                      |                                            v   v
  |                      |                                      Spark Streaming
  |                      |                                             |
  |                      |                                             v
  |                      |                                      Dashboard + history
  |                      +---------------------------+
  |                                                  v
  +-- Historical trades --> Trade Parquet -----> Spark batch --> Price divergence
```

`event_key` links contracts to the same event. `match_id` links verified
contracts across exchanges so Spark can compare their prices.

## Sections

[Sections](contract_matching/discovery/sections.json) groups events by section
and subsection. Each event stores the exchange IDs used to fetch its contracts.

```text
Section: Politics
└── Subsection: U.S. elections
    └── Event: 2028 U.S. presidential general election
        ├── Kalshi listing: KXPRESPERSON-28
        │   └── Contracts: one YES/NO question per listed candidate
        └── Polymarket listing: presidential-election-winner-2028
            └── Contracts: one YES/NO question per listed candidate
```

## Event-first run

Using the saved 2028 presidential election IDs, we fetched **179 real listings**
(51 Kalshi, 128 Polymarket) and sent them through Kafka. Spark found and ranked
**35 same-name candidate pairs**. All remain `needs_review` pending coded
settlement checks.

[Run instructions](contract_matching/discovery/README.md) ·
[Full results](contract_matching/discovery/examples/presidential-event-candidates.json)

## Real API example

YES quotes for Oklahoma City to win the 2026–27 NBA championship, fetched on
November 10, 2026 at 5:28 p.m. ET. The pair remains unverified.

| Exchange | Best bid | Best ask |
| --- | ---: | ---: |
| Kalshi | 14¢ | 15¢ |
| Polymarket | 15¢ | 16¢ |

For a verified binary pair, buy YES on one exchange and NO on the other.
If exactly one side pays $1, profit is the payout minus both purchase costs
and fees.

```text
Net profit = ($1 × paired quantity) − cost of both orders − total fees
```

At the observed 15¢ Kalshi YES ask, the Polymarket NO ask plus fees would
need to be under 85¢ per pair. This run captured YES quotes only. The planned
check uses fresh prices and available size for both directions.

[Kalshi market rules](https://kalshi.com/markets/kxnba/pro-basketball-champion?op_market_ticker=KXNBA-27-OKC) ·
[Polymarket market rules](https://polymarket.com/event/nba-2027-champion/will-oklahoma-city-thunder-win-the-2027-nba-finals)

## Historical trades

Store historical trades in Parquet. Spark would use the verified mapping
and a freshness window to measure the size and frequency of price gaps.
Settled listings can also help test matching against known pairs and near
misses.

## Potential feature: Related contracts

Use historical data to compare taking either of two related positions alone
with taking both. For example, pair an inflation contract with a Fed rate cut
contract and compare payouts across all four outcomes, including fees and
available size.

## Project status

| Component | Status |
| --- | --- |
| [Kafka ingestion](streaming/kafka/README.md) | Tested synthetic replay and one-shot REST snapshots from both exchanges |
| [Quote sample](streaming/kafka/examples/combined-market-quotes.json) | 20 snapshots replayed from Kafka |
| [Contract matching](contract_matching/README.md) | Exporter reads pairs already marked verified |
| [Spark quote comparison](streaming/spark/README.md) | Bounded Kafka replay for verified pairs |
| [Contract discovery and ranking](contract_matching/discovery/README.md) | Tested saved events in Politics and Sports through Kafka and Spark TF-IDF |
| [NBA example](contract_matching/discovery/examples/nba-section-candidates.json) | 66 real contracts and one candidate from a configured OKC alias |
| [Event crawler](contract_matching/discovery/README.md#discover-more-events) | Tested open, closed, and settled event discovery |
| Automatic event linking | Live crawls search Gamma for up to 100 Kalshi events, then link pairs scoring at least 0.90 |
| Persistent contract storage, settlement checks, and historical analysis | Planned |
| Continuous WebSocket feeds and dashboard | Planned |

## Quick start

Use the [Kafka guide](streaming/kafka/README.md) for quote collection and the
[event-first guide](contract_matching/discovery/README.md) to rank contract pairs.
