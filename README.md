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

The diagram shows the target workflow. The event-first run below tests the
middle of the discovery path with two event IDs supplied explicitly.

```text
Kalshi + Polymarket APIs
  |
  +-- Settled listings --> Label pairs and near misses ------------------+
  |                                                                     |
  +-- Active listings --> Shared event catalog --> Parquet snapshots    |
  |                              |                                      |
  |                              v                                      |
  |                   Find overlapping event keys                       |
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

The event catalog stores sections, shared event keys, and exchange event IDs.
The contracts dataset stores the individual listings and their settlement
rules. Both datasets use `event_key` to connect each contract to its event.
The saved catalog has one event today. Persistent contract storage is planned.

The mapping gives a verified Kalshi contract and its Polymarket counterpart
the same `match_id`. In the Spark demo, each quote looks up its mapping row by
`(exchange, contract_id, outcome)`. Then Spark compares quotes that share a
`match_id`.

## Shared event catalog

The [event catalog](contract_matching/politics/event_catalog.json) starts with
one shared event key. It stores the IDs used by both exchanges so future runs
can fetch the contracts by that key. The catalog can grow by adding more
events under each section and subsection. Automatic catalog refresh is planned.

```text
Section: Politics
└── Subsection: U.S. elections
    └── Event: 2028 U.S. presidential general election
        ├── Kalshi listing: KXPRESPERSON-28
        │   └── Contracts: one YES/NO question per listed candidate
        └── Polymarket listing: presidential-election-winner-2028
            └── Contracts: one YES/NO question per listed candidate
```

A section groups related events. An event identifies the race. A contract
asks about a specific outcome within that race, such as whether a particular
candidate wins.

For each event listed on both exchanges, Spark compares outcome labels and
ranks potential pairs. Only pairs that pass settlement checks move on to
price tracking. The run below tested one branch using two supplied event IDs.

## Event-first run

We supplied the event IDs for the 2028 U.S. presidential election, fetched
51 eligible Kalshi contracts and 128 eligible Polymarket contracts, and
published all 179 listings to Kafka. Spark found 35 pairs with the same
normalized YES label and ranked them with TF-IDF. Alexandria Ocasio-Cortez
was one of the top candidates at 0.9704 cosine similarity. All 35 candidates
remain `needs_review` pending coded settlement checks.

[Run instructions](contract_matching/politics/README.md) ·
[Full results](contract_matching/politics/examples/presidential-event-candidates.json)

## Real API example

We fetched YES quotes for Oklahoma City to win the 2026–27 NBA championship
from both exchanges on November 10, 2026 at 5:28 p.m. ET. The adapter recorded
the snapshots 52 milliseconds apart.

| Exchange | Best bid | Best ask |
| --- | ---: | ---: |
| Kalshi | 14¢ | 15¢ |
| Polymarket | 15¢ | 16¢ |

The OKC pair is **unverified**. These snapshots show what the APIs return
and how the dashboard could display quotes from both exchanges.

For contracts verified to settle as the same binary outcome, one way to
profit is to buy YES on one exchange and NO on the other. If exactly one
side pays $1, the difference between that payout and the combined cost is
the net profit.

```text
Net profit = ($1 × paired quantity) − cost of both orders − total fees
```

The system would check both directions using fresh YES and NO asks and the
available size at each price. A positive estimate depends on both orders
filling at the prices used in the calculation.

For OKC, the Kalshi YES ask was 15¢. In that direction, the Polymarket NO
purchase and fees would need to cost less than 85¢ per pair. We captured
YES quotes only, and settlement equivalence is still unverified, so this
snapshot gives us a break-even threshold.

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
| Spark quote comparison | Local bounded replay demo |
| [Political listings and candidate ranking](contract_matching/politics/README.md) | Tested a general politics sample and a targeted election run through Kafka and Spark TF-IDF |
| Automated event discovery, settlement checks, and historical trade analysis | Planned |
| Continuous WebSocket feeds and dashboard | Planned |

## Quick start

See the [Kafka guide](streaming/kafka/README.md) to run the replay demo or
publish a quote from either exchange.
