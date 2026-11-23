"""Compare contracts in Spark within proposed events or across a saved snapshot."""

import argparse
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.error import URLError
from urllib.parse import quote

from pyspark.sql import SparkSession, Window, functions as F

from publish_contract_listings import (
    KALSHI_API, POLYMARKET_API, get_json, kalshi_event_listings, polymarket_event_listings,
)


def fetch_contracts(job):
    exchange, event_id = job
    encoded_id = quote(event_id, safe="")
    try:
        if exchange == "kalshi":
            event = get_json(f"{KALSHI_API}/events/{encoded_id}", with_nested_markets="true")["event"]
            contracts = kalshi_event_listings(event)
        else:
            event = get_json(f"{POLYMARKET_API}/events/slug/{encoded_id}")
            contracts = polymarket_event_listings(event)
        return [{**contract, "event_id": event_id} for contract in contracts], None
    except (URLError, TimeoutError, ValueError, KeyError) as error:
        return [], {"exchange": exchange, "event_id": event_id, "error": str(error)}


def normalize(column):
    return F.trim(F.regexp_replace(F.lower(F.col(column)), r"\s+", " "))


def words(column):
    return F.filter(F.array_distinct(F.split(F.regexp_replace(
        normalize(column), r"[^\p{L}\p{N}]+", " ",
    ), " ")), lambda word: F.length(word) > 1)


def overlap(left, right):
    union_size = F.size(F.array_union(left, right))
    return F.when(union_size > 0, F.size(F.array_intersect(left, right)) / union_size).otherwise(0.0)


def compare(spark, events, contracts, direct=False, strict=False, recover=False):
    schema = """exchange STRING, event_id STRING, contract_id STRING, title STRING,
                yes_label STRING, rules STRING, close_time STRING, source_url STRING, rules_primary STRING, event_title STRING"""
    listings = spark.createDataFrame(
        [{name: row.get(name) for name in schema_fields} for row in contracts], schema,
    )
    pairs = spark.createDataFrame(events, "kalshi_event_ticker STRING, polymarket_event_slug STRING")
    kalshi = listings.where("exchange = 'kalshi'").alias("k")
    polymarket = listings.where("exchange = 'polymarket'").alias("p")
    event_keys = ["kalshi_event_ticker", "polymarket_event_slug"]
    if direct:
        pool = kalshi.crossJoin(polymarket).withColumn(
            event_keys[0], F.col("k.event_id"),
        ).withColumn(event_keys[1], F.col("p.event_id"))
    else:
        pool = pairs.join(kalshi, F.col("kalshi_event_ticker") == F.col("k.event_id")).join(
            polymarket, F.col("polymarket_event_slug") == F.col("p.event_id"),
        )
    joined = (
        pool
        .withColumn("same_yes_label", F.coalesce(
            (normalize("k.yes_label") != "") & (normalize("k.yes_label") == normalize("p.yes_label")),
            F.lit(False),
        ))
        .withColumn("question_similarity", overlap(words("k.title"), words("p.title")))
        .withColumn("rule_similarity", overlap(words("k.rules"), words("p.rules")))
        .withColumn("same_rule_text", F.coalesce(
            (normalize("k.rules") != "") & (normalize("k.rules") == normalize("p.rules")), F.lit(False),
        ))
        .cache()
    )
    if recover:
        outcome_label = lambda column: F.regexp_replace(normalize(column), r"[^\p{L}\p{N}]", "")
        left_label = outcome_label("k.yes_label")
        right_label = outcome_label("p.yes_label")
        event_similarity = overlap(words("k.event_title"), words("p.event_title"))
        specific_label = ~left_label.isin("", "yes", "no", "other")
        joined = joined.withColumn("event_similarity", event_similarity).withColumn(
            "same_outcome_in_similar_event",
            F.coalesce(specific_label & (left_label == right_label) & (event_similarity >= 0.5), F.lit(False)),
        )
    strongest = joined.where("same_yes_label OR question_similarity >= 0.5 OR same_rule_text")
    if direct:
        # Use the first settlement clause on older snapshots that stored combined rules.
        kalshi_question = F.coalesce(
            F.col("k.rules_primary"), F.regexp_extract("k.rules", r"^.*?(?=\.\s|$)", 0),
        )
        strongest = joined.withColumn("kalshi_question", kalshi_question)
        left_numbers = F.array_sort(F.array_distinct(
            F.regexp_extract_all("kalshi_question", F.lit(r"[+-]?\d[\d,]*(?:\.\d+)?"), 0),
        ))
        right_numbers = F.array_sort(F.array_distinct(
            F.regexp_extract_all("p.title", F.lit(r"[+-]?\d[\d,]*(?:\.\d+)?"), 0),
        ))
        wording_match = F.expr("settlement_question_similarity >= 0.45 OR question_similarity >= 0.55")
        outcome_match = F.col("same_yes_label")
        if recover:
            wording_match = wording_match | F.col("same_outcome_in_similar_event")
            outcome_match = outcome_match | F.col("same_outcome_in_similar_event")
        strongest = (
            strongest
            .withColumn("settlement_question_similarity", overlap(words("kalshi_question"), words("p.title")))
            .where(wording_match)
            .where(
                outcome_match
                | normalize("k.yes_label").isin("", "yes")
                | normalize("p.yes_label").isin("", "yes")
                | F.col("k.yes_label").isNull()
                | F.col("p.yes_label").isNull()
            )
            .where((F.size(left_numbers) == 0) | (F.size(right_numbers) == 0)
                   | (left_numbers == right_numbers))
        )
    ranking_keys = [F.col("k.contract_id")] if direct else event_keys
    extra_score = [F.desc("settlement_question_similarity")] if direct else []
    if recover:
        extra_score = [F.desc("same_outcome_in_similar_event"), F.desc("event_similarity"), *extra_score]
    if strict:
        # Extract geography from supported state-level race questions.
        # Use the title's year and party wording to keep the scope explicit.
        state_race = (
            r"^will (?:the )?(?:democratic party|democrats|republican party|republicans)"
            r" win (.+?) in (?:the )?20[0-9]{2} (?:u\.s\. )?presidential election\??$"
        )
        kalshi_place = F.regexp_extract(normalize("k.title"), state_race, 1)
        polymarket_place = F.regexp_extract(normalize("p.title"), state_race, 1)
        strongest = strongest.where(
            (kalshi_place == "") | (polymarket_place == "") | (kalshi_place == polymarket_place)
        )
    rank = Window.partitionBy(*ranking_keys).orderBy(
        *extra_score,
        F.desc("same_rule_text"), F.desc("same_yes_label"), F.desc("question_similarity"),
        F.desc("rule_similarity"), "k.contract_id", "p.contract_id",
    )
    results = strongest.withColumn("rank", F.row_number().over(rank)).where("rank <= 3")
    extra_fields = ["settlement_question_similarity"] if direct else []
    if recover:
        extra_fields += ["same_outcome_in_similar_event", "event_similarity"]
    evidence = results.select(
        *extra_fields,
        *event_keys, "rank", "same_yes_label", "question_similarity", "rule_similarity", "same_rule_text",
        F.lit("unverified").alias("settlement_status"),
        *[F.struct(*[F.col(f"{side}.{field}").alias(field) for field in schema_fields[2:]]).alias(exchange)
          for side, exchange in (("k", "kalshi"), ("p", "polymarket"))],
    ).orderBy(*event_keys, "rank")
    rows = [json.loads(row) for row in evidence.toJSON().collect()]
    if direct:
        proposed = set(events)
        for row in rows:
            row["outside_proposed_events"] = tuple(row[key] for key in event_keys) not in proposed
    return {
        "mode": "direct_recovery" if recover else "direct_strict" if strict else "direct" if direct else "within_proposed_events",
        "contract_comparisons": joined.count(),
        "event_pairs_with_contracts": joined.select(*event_keys).distinct().count(),
        "event_pairs_with_candidates": results.select(*event_keys).distinct().count(),
        "identical_rule_text_pairs": joined.where("same_rule_text").count(),
        "candidates": rows,
    }


schema_fields = ["exchange", "event_id", "contract_id", "title", "yes_label",
                 "rules", "close_time", "source_url", "rules_primary", "event_title"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("event_report", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--contracts", type=Path, required=True, help="Save or reuse fetched contract JSON")
    parser.add_argument("--direct", action="store_true", help="Compare across all events in the contract snapshot")
    parser.add_argument("--strict", action="store_true", help="Reject conflicting state-level race locations")
    parser.add_argument("--recover", action="store_true",
                        help="Also retrieve matching outcome labels under similar event titles")
    args = parser.parse_args()
    if args.recover and not (args.direct and args.strict):
        parser.error("--recover requires --direct and --strict")
    if args.strict and not args.direct:
        parser.error("--strict requires --direct")
    if len({path.resolve() for path in (args.event_report, args.contracts, args.output)}) != 3:
        parser.error("Use distinct input, contracts, and output paths")

    candidates = json.loads(args.event_report.read_text(encoding="utf-8"))["candidates"]
    events = sorted({(row["kalshi_event_ticker"], row["polymarket_event_slug"]) for row in candidates})
    jobs = sorted({(exchange, pair[index]) for pair in events
                   for index, exchange in enumerate(("kalshi", "polymarket"))})
    snapshot = None
    if args.contracts.exists():
        snapshot = json.loads(args.contracts.read_text(encoding="utf-8"))
        if snapshot["jobs"] != [list(job) for job in jobs]:
            parser.error("Contract snapshot covers different events. Use a fresh --contracts path.")
    if snapshot is None:
        contracts, failures = [], []
        with ThreadPoolExecutor(max_workers=3) as pool:
            for rows, error in pool.map(fetch_contracts, jobs):
                contracts.extend(rows)
                if error:
                    failures.append(error)
        snapshot = {"jobs": jobs, "contracts": contracts, "failures": failures}
        args.contracts.write_text(json.dumps(snapshot, indent=2) + "\n", encoding="utf-8")

    contracts = snapshot["contracts"]
    if not contracts:
        raise RuntimeError("No eligible contracts were retrieved")
    spark = SparkSession.builder.appName("Compare candidate event contracts").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        result = compare(spark, events, contracts, args.direct, args.strict, args.recover)
        result.update(
            proposed_event_pairs=len(events), distinct_events=len(jobs),
            contracts_fetched=len(contracts), fetch_failures=snapshot["failures"],
        )
        args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(f"Compared {result['contract_comparisons']} contract pairs across "
              f"{result['event_pairs_with_contracts']} proposed event pairs.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
