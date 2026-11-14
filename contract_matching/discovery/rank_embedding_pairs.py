"""Generate local sentence embeddings and rank eligible contract pairs in Spark."""

import argparse
import json
from pathlib import Path


DEFAULT_MODEL = "sentence-transformers/all-MiniLM-L6-v2"


def contract_text(contract):
    return "\n".join([
        f"Event: {contract.get('event_title') or ''}",
        f"Question: {contract.get('title') or ''}",
        f"YES outcome: {contract.get('yes_label') or ''}",
    ])


def embed_contracts(contracts, model):
    return model.encode(
        [contract_text(contract) for contract in contracts],
        normalize_embeddings=True,
        convert_to_numpy=True,
        show_progress_bar=True,
    )


def rank_pairs(spark, contracts, embeddings, event_pairs=None, top_k=None,
               same_outcome=False, top=None):
    """Use Spark joins, cosine scores, and windows to rank each Kalshi contract."""
    from pyspark.sql import Window, functions as F

    if top_k is not None and top_k < 1:
        raise ValueError("top_k must be positive")
    if len(contracts) != len(embeddings):
        raise ValueError("Each contract must have exactly one embedding")

    listings = spark.createDataFrame(
        [
            (index, contract["exchange"], contract.get("event_id"),
             contract["contract_id"], contract.get("event_key"),
             contract.get("outcome_label") or contract.get("yes_label"),
             [float(value) for value in vector])
            for index, (contract, vector) in enumerate(zip(contracts, embeddings))
        ],
        "record_index INT, exchange STRING, event_id STRING, "
        "contract_id STRING, event_key STRING, outcome_label STRING, embedding ARRAY<DOUBLE>",
    )
    if same_outcome:
        listings = listings.withColumn(
            "normalized_outcome",
            F.regexp_replace(F.lower("outcome_label"), r"[^\p{L}\p{N}]", ""),
        ).where("normalized_outcome <> ''")
    kalshi = listings.where("exchange = 'kalshi'").alias("k")
    polymarket = listings.where("exchange = 'polymarket'").alias("p")
    if event_pairs is None:
        eligible = kalshi.join(
            polymarket, F.col("k.event_key").eqNullSafe(F.col("p.event_key")),
        )
    else:
        events = spark.createDataFrame(
            sorted(set(event_pairs)),
            "kalshi_event_ticker STRING, polymarket_event_slug STRING",
        )
        eligible = events.join(
            kalshi, F.col("kalshi_event_ticker") == F.col("k.event_id"),
        ).join(
            polymarket, F.col("polymarket_event_slug") == F.col("p.event_id"),
        )
    if same_outcome:
        eligible = eligible.where(F.col("k.normalized_outcome") == F.col("p.normalized_outcome"))
    # encode() returns unit vectors, so their dot product is cosine similarity.
    scored = eligible.withColumn("score", F.expr(
        "aggregate(zip_with(k.embedding, p.embedding, (a, b) -> a * b), "
        "cast(0 as double), (total, value) -> total + value)"
    ))
    window = Window.partitionBy("k.record_index").orderBy(
        F.desc("score"), F.col("p.contract_id"), F.col("p.record_index"),
    )
    ranked = scored.where(F.col("score") > 0).withColumn("rank", F.row_number().over(window))
    if top_k is not None:
        ranked = ranked.where(F.col("rank") <= top_k)
    ranked = ranked.orderBy(F.desc("score"), "k.contract_id", "p.contract_id")
    if top is not None:
        ranked = ranked.limit(top)
    event_columns = (
        [F.col("k.event_key").alias("event_key")]
        if event_pairs is None else
        [F.col("kalshi_event_ticker"), F.col("polymarket_event_slug")]
    )
    ranked = ranked.select(
        *event_columns, "rank",
        F.round("score", 6).alias("embedding_similarity"),
        F.col("k.record_index").alias("kalshi_index"),
        F.col("p.record_index").alias("polymarket_index"),
    )
    # Only the top candidates return to Python; preserve all source metadata.
    candidates = []
    for row in ranked.collect():
        candidate = row.asDict()
        candidate["kalshi"] = contracts[candidate.pop("kalshi_index")]
        candidate["polymarket"] = contracts[candidate.pop("polymarket_index")]
        candidate["status"] = "needs_review"
        candidates.append(candidate)
    return candidates


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--contracts", type=Path, help="Saved contract snapshot")
    source.add_argument("--topic", help="Kafka listings topic")
    parser.add_argument("--broker", default="127.0.0.1:9092")
    parser.add_argument("--event-report", type=Path, help="Required with --contracts")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--model", default=DEFAULT_MODEL)
    parser.add_argument("--top-k", type=int, help="Maximum candidates per Kalshi contract; snapshot default: 5")
    parser.add_argument("--top", type=int, help="Maximum candidates overall; Kafka default: 10")
    parser.add_argument("--same-outcome", "--same-candidate", action="store_true")
    args = parser.parse_args()
    if bool(args.contracts) != bool(args.event_report):
        parser.error("Provide --contracts and --event-report together")
    for name in ("top_k", "top"):
        value = getattr(args, name)
        if value is not None and value < 1:
            parser.error(f"--{name.replace('_', '-')} must be positive")
    if args.top_k is None and args.top is None:
        if args.topic:
            args.top = 10
        else:
            args.top_k = 5
    if any(args.output.resolve() == path.resolve()
           for path in (args.contracts, args.event_report) if path is not None):
        parser.error("Output must not overwrite an input file")

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("Embedding contract pair ranking").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        run(spark, args, parser)
    finally:
        spark.stop()


def run(spark, args, parser):
    event_pairs = None
    if args.topic:
        from pyspark.sql import functions as F
        from rank_contract_pairs import LISTING_SCHEMA

        messages = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", args.broker)
            .option("subscribe", args.topic)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
        )
        listings = messages.select(
            F.from_json(F.col("value").cast("string"), LISTING_SCHEMA).alias("listing")
        ).select("listing.*")
        source_contracts = [row.asDict() for row in listings.collect()]
    else:
        snapshot = json.loads(args.contracts.read_text(encoding="utf-8"))
        report = json.loads(args.event_report.read_text(encoding="utf-8"))
        event_pairs = {
            (pair["kalshi_event_ticker"], pair["polymarket_event_slug"])
            for pair in report["candidates"]
        }
        if not event_pairs:
            parser.error("Event report must contain proposed event pairs")
        source_contracts = snapshot["contracts"]
    contracts = []
    seen = set()
    for contract in source_contracts:
        exchange = contract["exchange"]
        if exchange not in {"kalshi", "polymarket"}:
            continue
        if contract.get("outcome", "YES") != "YES":
            continue
        key = (exchange, contract["contract_id"])
        if key not in seen:
            seen.add(key)
            contracts.append(contract)
    counts = {exchange: sum(c["exchange"] == exchange for c in contracts)
              for exchange in ("kalshi", "polymarket")}
    if not all(counts.values()):
        parser.error("Input must contain eligible contracts from both exchanges")

    from sentence_transformers import SentenceTransformer

    model = SentenceTransformer(args.model)
    embeddings = embed_contracts(contracts, model)
    candidates = rank_pairs(
        spark, contracts, embeddings, event_pairs, args.top_k,
        same_outcome=args.same_outcome, top=args.top,
    )
    result = {
        "embedding_model": args.model,
        "text_fields": ["event_title", "title", "yes_label"],
        "contracts_file": str(args.contracts) if args.contracts else None,
        "event_report": str(args.event_report) if args.event_report else None,
        "contracts_embedded": len(contracts),
        "proposed_event_pairs": len(event_pairs) if event_pairs is not None else None,
        "topic": args.topic,
        "listing_counts": counts,
        "same_outcome": args.same_outcome,
        "top": args.top,
        "top_k": args.top_k,
        "candidates": candidates,
    }
    args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(f"Saved {len(candidates)} candidates to {args.output}")


if __name__ == "__main__":
    main()
