"""Compare WebSocket books from Kafka with Spark. No REST price requests."""

import os
from datetime import datetime, timezone

from helpers.kafka import create_consumer, read_records
from helpers.live_quotes import (
    empty_quote,
    load_pairs,
    load_seed,
    merge_quote,
    save_json,
)
from helpers.matching import compatible_outcomes
from quotes import compare_quotes, create_spark
from settings import stage_settings


def apply_updates(pairs, cache, records, section="all", threshold=0.9):
    changed = False
    for record in records:
        pair = record.get("match", {})
        if (
            not compatible_outcomes(pair)
            or float(pair.get("cosine_similarity", 0)) <= threshold
            or section != "all"
            and pair.get("section") != section
        ):
            continue
        if not all(
            pair.get(k)
            for k in ("match_id", "kalshi_contract_id", "polymarket_contract_id")
        ):
            continue
        pairs[pair["match_id"]] = pair
        for quote in record.get("quotes", []):
            changed = merge_quote(cache, quote) or changed
    return changed


def run(spark, config):
    section = os.environ.get("BD_SECTION", "all")
    pairs = {
        key: pair
        for key, pair in load_pairs(config.data_dir, section).items()
        if float(pair.get("cosine_similarity", 0)) > config.threshold
    }
    cache = load_seed(config.data_dir)
    consumer = create_consumer(config.broker, config.input_topic, config.group)
    try:
        while True:
            with read_records(
                config.broker,
                config.input_topic,
                config.group,
                config.idle_seconds,
                config.max_records,
                consumer=consumer,
            ) as records:
                changed = apply_updates(
                    pairs, cache, records, section, config.threshold
                )
                if changed and pairs:
                    for pair in pairs.values():
                        for venue in ("kalshi", "polymarket"):
                            key = (venue, str(pair[f"{venue}_contract_id"]))
                            if key not in cache:
                                placeholder = empty_quote(
                                    *key, error="Waiting for WebSocket snapshot"
                                )
                                # A placeholder must never outrank a delayed, valid Kafka snapshot.
                                placeholder["fetched_at"] = datetime.fromtimestamp(
                                    0, timezone.utc
                                )
                                cache[key] = placeholder
                    try:
                        compare_quotes(spark, config, list(pairs.values()), cache)
                        save_json(
                            config.data_dir / "quote_cache.json", list(cache.values())
                        )
                        print(
                            f"Compared {len(pairs)} pairs using WebSocket updates",
                            flush=True,
                        )
                    finally:
                        spark.catalog.clearCache()
    finally:
        consumer.close()


def main():
    config = stage_settings("live")
    spark = create_spark()
    try:
        run(spark, config)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
