"""Replay a small Kafka topic and compare the latest mapped quotes."""

import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


QUOTE_SCHEMA = """
    exchange STRING, contract_id STRING, outcome STRING,
    best_bid DECIMAL(12, 8), best_ask DECIMAL(12, 8), ingested_at TIMESTAMP
"""
JOIN_KEYS = ["exchange", "contract_id", "outcome"]


def compare_quotes(quotes):
    # Spark compares structs field by field, so time and offset pick the latest quote.
    quote = F.struct("ingested_at", "offset", "contract_id", "best_bid", "best_ask")
    latest = quotes.groupBy("match_id").agg(
        F.max(F.when(F.col("exchange") == "kalshi", quote)).alias("kalshi"),
        F.max(F.when(F.col("exchange") == "polymarket", quote)).alias("polymarket"),
    )
    return latest.where("kalshi IS NOT NULL AND polymarket IS NOT NULL").select(
        "match_id",
        F.col("kalshi.contract_id").alias("kalshi_ticker"),
        F.col("kalshi.best_bid").alias("kalshi_bid"),
        F.col("kalshi.best_ask").alias("kalshi_ask"),
        F.col("polymarket.contract_id").alias("polymarket_token_id"),
        F.col("polymarket.best_bid").alias("polymarket_bid"),
        F.col("polymarket.best_ask").alias("polymarket_ask"),
    ).orderBy("match_id")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", default="127.0.0.1:9092")
    parser.add_argument("--topic", required=True)
    parser.add_argument("--mapping", type=Path, required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("Matched quote demo").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        mapping = spark.createDataFrame(
            json.loads(args.mapping.read_text(encoding="utf-8")),
            "exchange STRING, contract_id STRING, outcome STRING, match_id STRING",
        )
        messages = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.broker)
            .option("subscribe", args.topic)
            .option("startingOffsets", "earliest")
            .load()
        )
        quotes = messages.select(
            F.from_json(F.col("value").cast("string"), QUOTE_SCHEMA).alias("quote"),
            "offset",
        ).select("quote.*", "offset")
        matched = quotes.join(F.broadcast(mapping), JOIN_KEYS)

        # Keep the bounded replay in memory for this local demo.
        query = (
            matched.writeStream.format("memory")
            .queryName("matched_quotes")
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
        comparisons = compare_quotes(spark.table("matched_quotes"))
        print(json.dumps([json.loads(row) for row in comparisons.toJSON().collect()], indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
