# Contract discovery and ranking

Collect 10 active binary listings from each exchange, publish the metadata to a
fresh Kafka topic, and use Spark to rank cross-exchange candidates by TF-IDF
cosine similarity.

The sample takes one eligible contract per event. Kalshi uses API order for
the Politics and Elections categories. Polymarket orders its politics events
by reported volume. The sample is a reproducible Kafka replay once collected.

## Run

Start Kafka and install the [Python Kafka client](../../streaming/kafka/requirements.txt).
From the repository root, run the collector and copy the topic it prints.

```sh
python3 contract_matching/discovery/publish_contract_listings.py --broker 127.0.0.1:9092
```

Use Spark 4.2.0 with Scala 2.13 and Java 21 for the ranking job. Install NumPy
in the Python environment Spark uses (`python3 -m pip install numpy`). Pass
`--broker` to the ranking job too if Kafka is on a different port.

```sh
spark-submit --master 'local[2]' \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \
  contract_matching/discovery/rank_contract_pairs.py \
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
MIN_SIMILARITY=0.60 bash contract_matching/discovery/find_candidates.sh contract-candidates.json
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
`streaming/kafka/kafka_contract_records.py`.

## Compare contracts for one event

Use a shared key from [sections.json](sections.json) to look up
both exchange event IDs. This mode fetches all eligible binary contracts
returned for those events. For an event outside the saved sections, supply both
`--kalshi-event` and `--polymarket-event` directly.

```sh
python3 contract_matching/discovery/publish_contract_listings.py \
  --event-key us-president-2028-general

spark-submit --master 'local[2]' \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \
  contract_matching/discovery/rank_contract_pairs.py \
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
python3 contract_matching/discovery/publish_contract_listings.py \
  --event-key nba-championship-2027
```

Pass the resulting topic to the same Spark command above. The NBA entry
includes one alias for the observed labels `Oklahoma City` and `Oklahoma City
Thunder`. The collector keeps the source label and adds the canonical label.
Add more aliases to the relevant event as needed. Spark limits keyed
comparisons to the same event and keeps the results pending settlement checks.

## Discover more events

Run the crawler from the repo root. It saves Kalshi categories and series,
Polymarket tags, and the event IDs needed for later requests.

```sh
python3 contract_matching/discovery/discover_events.py \
  --max-pages 2 --output sections-discovered.json
```

Omit `--output` to refresh the repository's `sections.json`. The crawler
preserves saved event links and adds unfamiliar events under keys such as
`kalshi:KXELONMARS-99`. The crawler automatically links NBA championships and U.S. presidential
general elections using exchange series or tags and the year in the event
title. It saves both IDs under a shared key when exactly one listing from
each exchange qualifies. Unrecognized or ambiguous listings stay in Sections
for later scans. Event links still need contract settlement checks downstream.

With Kafka running, fetch contracts for a discovered entry by key.

```sh
python3 contract_matching/discovery/publish_contract_listings.py \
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

The crawler maps Kalshi categories and Polymarket tags to shared sections
before scoring candidates. Within a section, it scores titles using weighted
word overlap. When both listings provide subtitles, subtitle overlap counts
for 20% of the score and conflicting numeric tokens exclude the pair. When
either subtitle is absent, the title supplies the full score.
Use `--report event-candidates.json` to save pairs scoring at least 0.55.
The report distinguishes candidates from saved links. Generic automatic links
require one identical title per exchange after normalizing case and whitespace,
an explicit year, compatible section labels, and agreement between subtitles
when both are supplied. Existing family
rules can link titles that use different wording.

Use `--from-sections saved-sections.json` to repeat matching on the same API
snapshot. Unlinked candidates remain searchable for future scans.

### Search Polymarket from Kalshi events

Add `--search-limit 100` to search Polymarket for up to 100 open Kalshi
events. Each event supplies its title and a shorter keyword query. The crawler
deduplicates returned open events by slug and applies the same linking rules
to the expanded set. Use `--report event-candidates.json` to see which slugs
each search returned and whether it found a counterpart linked by the code.
Use `--from-sections` to compare search against an existing snapshot.
