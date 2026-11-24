# Contract discovery and ranking

Collect 10 active binary listings from each exchange, publish the metadata to a
fresh Kafka topic, and use Spark to rank cross-exchange candidates by TF-IDF
cosine similarity.

The sample takes one eligible contract per event. Kalshi uses API order for
the Politics and Elections categories. Polymarket orders its politics events
by reported volume. The sample is a reproducible Kafka replay once collected.

## Run

Start Kafka and install the [Python Kafka client](../../../streaming/kafka/requirements.txt).
From the repository root, run the collector and copy the topic it prints.

```sh
python3 "Backups/initial code/contract_matching/discovery/publish_contract_listings.py" --broker 127.0.0.1:9092
```

Use Spark 4.2.0 with Scala 2.13 and Java 21 for the ranking job. Install NumPy
in the Python environment Spark uses (`python3 -m pip install numpy`). Pass
`--broker` to the ranking job too if Kafka is on a different port.

```sh
spark-submit --master 'local[2]' \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \
  "Backups/initial code/contract_matching/discovery/rank_contract_pairs.py" \
  --topic YOUR_TOPIC --output contract-candidates.json
```

Spark fits TF-IDF across both exchanges' titles and outcome labels. The demo
scores all 100 cross-exchange pairs and exports up to 10 with positive
similarity. Each includes both contract IDs, rules, and source links. The
`needs_review` status keeps these candidates out of the verified quote mapping.
At larger volumes, group listings by structured fields such as country,
election year, and office before scoring pairs.

## Fetch and filter in one run

With Kafka running and the same Python and Spark setup, run from the repo root.

```sh
MIN_SIMILARITY=0.60 bash "Backups/initial code/contract_matching/discovery/find_candidates.sh" contract-candidates.json
```

The threshold applies to the full-precision score before ranking. An empty
candidate list means no pair cleared the cutoff. The cutoff ranks wording
similarity and should be tuned against labeled pairs. Qualifying pairs still
need settlement checks before prices are compared.

## How the files connect

```text
Event APIs --> discover_events.py --> sections.json
sections.json --> publish_contract_listings.py --> Kafka
Kafka --> rank_contract_pairs.py --> Candidate pairs JSON
```

The crawler refreshes `sections.json`. The publisher uses the saved event
IDs to fetch contracts and sends them to Kafka through
`Backups/streaming/kafka/kafka_contract_records.py`.

## Compare contracts for one event

Use a shared key from [sections.json](sections.json) to look up
both exchange event IDs. This mode fetches all eligible binary contracts
returned for those events. For an event outside the saved sections, supply both
`--kalshi-event` and `--polymarket-event` directly.

```sh
python3 "Backups/initial code/contract_matching/discovery/publish_contract_listings.py" \
  --event-key us-president-2028-general

spark-submit --master 'local[2]' \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \
  "Backups/initial code/contract_matching/discovery/rank_contract_pairs.py" \
  --topic YOUR_TOPIC --same-outcome --top 1000 \
  --output presidential-event-candidates.json
```

Spark compares only contracts with the same normalized YES label. For example,
`J.D. Vance` and `JD Vance` normalize to the same name. TF-IDF ranks those
pairs. Settlement equivalence remains unverified.

The Sections dataset starts with the two event IDs used in the first election run. To expand discovery, build event
keys from fields appropriate to the category, then look for keys present in
both exchanges’ event listings. Election keys can use jurisdiction, year, office,
and race type. Sports keys can use league, season, and fixture. Economic
release keys can use indicator, geography, and reference period.

## Run another section

Use `--kalshi-category Sports --polymarket-tag nba` to sample each exchange's
listings with its own section filter. Section samples support discovery.
For a comparison scoped to a shared event, select an entry in
[sections.json](sections.json) using `--event-key`.

```sh
python3 "Backups/initial code/contract_matching/discovery/publish_contract_listings.py" \
  --event-key nba-championship-2027
```

Pass the resulting topic to the same Spark command above. The NBA entry
includes one alias for the observed labels `Oklahoma City` and `Oklahoma City
Thunder`. The collector keeps the source label and adds the canonical label.
Add more aliases to the relevant event as needed. Spark limits keyed
comparisons to the same event and keeps the results pending settlement checks.

## Discover more events

Run the crawler from the repo root. By default it searches Gamma for up to
100 open Kalshi events before matching the combined listings. It saves
the source categories, tags, and IDs needed for later requests.

```sh
python3 "Backups/initial code/contract_matching/discovery/discover_events.py" \
  --output sections-discovered.json --report event-candidates.json
```

Omit `--output` to refresh the repository's `sections.json`. The crawler
preserves saved event links and adds unfamiliar events under keys such as
`kalshi:KXELONMARS-99`. The matcher applies the same checks across sections.
Listings with insufficient or conflicting evidence stay available for later
scans. Contract settlement checks still follow event linking.

With Kafka running, fetch contracts for a discovered entry by key.

```sh
python3 "Backups/initial code/contract_matching/discovery/publish_contract_listings.py" \
  --sections-file sections-discovered.json --event-key kalshi:KXELONMARS-99
```

The publisher calls whichever exchange IDs the entry contains. Spark ranking
requires listings from both exchanges, so use a shared event entry for that step.

Add `--include-closed` to crawl Kalshi's closed and settled listings and
Polymarket's closed listings. Each exchange gets its own status in the saved
entry. The page limit applies to each status scan. Entries outside the scanned
pages keep their previous status. These records are event metadata for
historical discovery. Fetching expired contracts or historical trades is a
separate step.

### Find candidate events across sections

The crawler ranks titles by weighted word overlap across sections. It also
uses subtitles when both exchanges supply them. Conflicting years or subtitle
numbers exclude a pair. A candidate scoring at least 0.90 qualifies for an
automatic event link. If multiple candidates share an exchange event, the
highest-scoring pair gets priority because Sections stores one ID per exchange.
Contract settlement is checked separately.
The report keeps unlinked candidates visible.

Use `--from-sections saved-sections.json` to repeat matching on the same API
snapshot. Unlinked candidates remain searchable for future scans.

### Search Polymarket from Kalshi events

A live crawl searches Polymarket for up to 100 open Kalshi events by default.
Use `--search-limit` to change that count or set it to zero to skip search. Each event supplies its title and a shorter keyword query. The crawler
deduplicates returned open events by slug and applies the same linking rules
to the expanded set. Use `--report event-candidates.json` to see which slugs
each search returned and whether it found a counterpart linked by the code.
Use `--from-sections` to compare search against an existing snapshot.

In a [benchmark on 101 real Kalshi events](examples/targeted-gamma-benchmark.json),
targeted Gamma search raised the number of automatic event links from two to
five at the same 0.90 cutoff. It found the Georgia listing that the saved
Polymarket pages had missed. The count measures event links before settlement
verification.

### Start with Polymarket

Use `--polymarket-first` to look up Polymarket events in a local index of
Kalshi listings. This mode scans at least 10 Kalshi pages by default and
uses the same automatic linking checks. Use `--kalshi-pages` to set the
Kalshi page count. The Polymarket search API is optional in this mode.
Set `--search-limit` to also run the Kalshi-to-Polymarket API search.

```sh
python3 "Backups/initial code/contract_matching/discovery/discover_events.py" \
  --polymarket-first --max-pages 3 \
  --output sections-discovered.json --report polymarket-first-results.json
```

### Compare contracts under proposed events

Pass a crawler report to fetch each distinct event once and compare its active
binary contracts in Spark.

```sh
spark-submit --master 'local[2]' "Backups/initial code/contract_matching/discovery/compare_event_contracts.py" \
  event-candidates.json --contracts contracts.json --output contract-evidence.json
```

Reuse the contract snapshot to rerun the analysis without API calls. Use a
new snapshot path to refresh the contracts. The report ranks up to three
contract pairs per proposed event pair using YES labels, question overlap,
and rule overlap. All results remain unverified until settlement equivalence
is established.

Add `--direct` to compare all Kalshi and Polymarket contracts in the snapshot,
including contracts whose parent events were never proposed as a pair. Spark
scores the Polymarket question against Kalshi's primary rule. For older
snapshots it uses the first sentence of Kalshi's combined rules. It filters
conflicting specific YES labels and explicit numbers when both sides have
them, then keeps up to three candidates per Kalshi contract. The report
marks candidates outside the original event pairs. The snapshot still covers
the events from the crawler report, and settlement status remains unverified.

### Link events using contract outcomes

After fetching the contract snapshot, run:

```sh
python3 "Backups/initial code/contract_matching/discovery/link_events_by_outcomes.py" event-candidates.json \
  --contracts contracts.json --sections sections-discovered.json \
  --output sections-linked.json --report event-link-evidence.json
```

The linker requires at least three distinct shared outcome labels, at least
75% coverage of the larger outcome list, and supporting wording in the
contract questions and rules for at least 75% of shared labels. Each event
must have exactly one eligible counterpart. Use the resulting event key with
`publish_contract_listings.py --sections-file sections-linked.json --event-key KEY`.
These links identify parent events. Settlement remains unverified.
