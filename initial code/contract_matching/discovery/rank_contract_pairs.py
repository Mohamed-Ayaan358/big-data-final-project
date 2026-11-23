"""Rank cross-exchange contract listings from a bounded Kafka snapshot."""

import argparse
import json
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.feature import CountVectorizer, IDF, Normalizer, RegexTokenizer, StopWordsRemover
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F


LISTING_SCHEMA = """
    exchange STRING, contract_id STRING, outcome STRING, event_title STRING,
    title STRING, yes_label STRING, rules STRING, close_time STRING,
    source_url STRING, fetched_at STRING, event_key STRING, outcome_label STRING
"""


def rank_candidates(listings, top, min_similarity=0.0, same_outcome=False):
    titles = listings.withColumn("text", F.concat_ws(" ", "event_title", "title", "yes_label"))
    features = Pipeline(stages=[
        RegexTokenizer(inputCol="text", outputCol="words", pattern=r"[^\p{L}\p{N}]+"),
        StopWordsRemover(inputCol="words", outputCol="terms"),
        CountVectorizer(inputCol="terms", outputCol="counts"),
        IDF(inputCol="counts", outputCol="tfidf"),
        Normalizer(inputCol="tfidf", outputCol="unit_vector"),
    ]).fit(titles).transform(titles)
    vectors = features.withColumn("vector", vector_to_array("unit_vector"))
    if same_outcome:
        # Treat punctuation differences such as J.D. versus JD as equivalent.
        vectors = vectors.withColumn(
            "normalized_outcome", F.regexp_replace(F.lower(F.coalesce("outcome_label", "yes_label")), r"[^\p{L}\p{N}]", ""),
        ).where("normalized_outcome <> ''")
    kalshi = vectors.where("exchange = 'kalshi'").alias("k")
    polymarket = vectors.where("exchange = 'polymarket'").alias("p")

    # The dot product of two unit vectors is their cosine similarity.
    same_event = F.col("k.event_key").eqNullSafe(F.col("p.event_key"))
    if same_outcome:
        same_event = same_event & (F.col("k.normalized_outcome") == F.col("p.normalized_outcome"))
    pairs = kalshi.join(polymarket, same_event)
    scored = pairs.withColumn("score", F.expr(
        "aggregate(zip_with(k.vector, p.vector, (a, b) -> a * b), "
        "cast(0 as double), (total, value) -> total + value)"
    ))
    columns = ["contract_id", "event_title", "title", "yes_label", "rules", "close_time", "source_url"]
    ranked = (
        scored.where((F.col("score") > 0) & (F.col("score") >= min_similarity))
        .orderBy(F.desc("score"), "k.contract_id", "p.contract_id")
        .limit(top)
        .select(
            F.col("k.event_key").alias("event_key"),
            F.round("score", 4).alias("cosine_similarity"),
            F.lit("needs_review").alias("status"),
            F.struct(*[F.col(f"k.{name}") for name in columns]).alias("kalshi"),
            F.struct(*[F.col(f"p.{name}") for name in columns]).alias("polymarket"),
        )
    )

    return ranked, pairs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", default="127.0.0.1:9092")
    parser.add_argument("--topic", required=True)
    parser.add_argument("--top", type=int, default=10)
    parser.add_argument("--min-similarity", type=float, default=0.0)
    parser.add_argument("--same-outcome", "--same-candidate", action="store_true")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if args.top < 1:
        parser.error("--top must be positive")

    if not 0 <= args.min_similarity <= 1:
        parser.error("--min-similarity must be between 0 and 1")

    spark = SparkSession.builder.appName("Contract pair ranking").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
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
        ).select("listing.*").cache()
        counts = {row.exchange: row["count"] for row in listings.groupBy("exchange").count().collect()}
        if not counts.get("kalshi") or not counts.get("polymarket"):
            raise ValueError("The topic must contain listings from both exchanges")

        ranked, pairs = rank_candidates(
            listings, args.top, args.min_similarity, args.same_outcome,
        )
        candidates = [json.loads(row) for row in ranked.toJSON().collect()]
        result = {
            "topic": args.topic,
            "listing_counts": counts,
            "pairs_scored": pairs.count(),
            "min_similarity": args.min_similarity,
            "candidates": candidates,
        }
        args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(f"Scored {result['pairs_scored']} pairs and saved {len(candidates)} candidates.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
