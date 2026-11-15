"""Fetch live prices for ranked Kalshi/Polymarket candidate pairs and list them side by side in Spark.

Input: the JSON written by the embedding ranking script (its "candidates" list), from a
file or from stdin ('-'). Each contract needs a source URL (default field: "source_url").
"""

import argparse
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def to_float(value):
    try:
        return None if value in (None, "") else float(value)
    except (TypeError, ValueError):
        return None


def parse_kalshi(body):
    market = body.get("market", body)
    return {
        "market_id": market.get("ticker"),
        "yes_ask": to_float(market.get("yes_ask_dollars")),
        "no_ask": to_float(market.get("no_ask_dollars")),
        "is_open": market.get("status") in ("open", "active"),
    }


def parse_polymarket(body, wanted_label=None):
    market = body[0] if isinstance(body, list) and body else body
    # Gamma returns these two fields as JSON-encoded strings, e.g. '["Yes", "No"]'.
    labels = json.loads(market.get("outcomes") or "[]")
    prices = [to_float(p) for p in json.loads(market.get("outcomePrices") or "[]")]
    by_label = {str(l).strip().lower(): p for l, p in zip(labels, prices)}

    yes, no = by_label.get("yes"), by_label.get("no")
    if yes is None and wanted_label:  # non Yes/No market: match on the contract's label
        yes = by_label.get(str(wanted_label).strip().lower())
        if yes is not None and len(prices) == 2:
            no = round(1 - yes, 6)
    return {
        "market_id": market.get("slug") or market.get("id"),
        "yes_ask": yes,
        "no_ask": no,
        "is_open": bool(market.get("active")) and not market.get("closed")
                   and market.get("acceptingOrders") is not False,
    }


def fetch_one(row, timeout, retries):
    import requests

    exchange, url, label = row
    out = {"exchange": exchange, "url": url, "ok": False, "error": None,
           "market_id": None, "yes_ask": None, "no_ask": None, "is_open": None}
    for attempt in range(retries + 1):
        try:
            response = requests.get(url, timeout=timeout)
            if response.status_code == 429 and attempt < retries:
                time.sleep(2 ** attempt)
                continue
            response.raise_for_status()
            body = response.json()
            parsed = (parse_kalshi(body) if exchange == "kalshi"
                      else parse_polymarket(body, label))
            out.update(parsed, ok=True, error=None)
            return out
        except Exception as exc:  # keep the job alive; record the failure
            out["error"] = f"{type(exc).__name__}: {exc}"
    return out


def fetch_partition(rows, workers, timeout, retries):
    """Runs on executors: one thread pool per partition."""
    rows = list(rows)
    if not rows:
        return iter(())
    with ThreadPoolExecutor(max_workers=workers) as pool:
        return iter(list(pool.map(lambda r: fetch_one(r, timeout, retries), rows)))


def combine(spark, candidates, url_field, workers, timeout, retries, partitions):
    from pyspark.sql import Row, functions as F
    from pyspark.sql.types import (BooleanType, DoubleType, StringType,
                                   StructField, StructType)

    pairs_df = spark.createDataFrame(
        [
            (c.get("event_key"), c.get("rank"), c.get("embedding_similarity"),
             c["kalshi"].get("contract_id"), c["kalshi"].get("title"), c["kalshi"].get(url_field),
             c["polymarket"].get("contract_id"), c["polymarket"].get("title"),
             c["polymarket"].get(url_field),
             c["polymarket"].get("outcome_label") or c["polymarket"].get("yes_label"))
            for c in candidates
        ],
        "event_key STRING, rank INT, embedding_similarity DOUBLE, "
        "k_contract_id STRING, k_title STRING, k_url STRING, "
        "p_contract_id STRING, p_title STRING, p_url STRING, p_label STRING",
    )

    # Fetch each distinct URL once, in parallel across partitions and threads.
    requests_rdd = (
        pairs_df.select(F.lit("kalshi").alias("e"), F.col("k_url").alias("u"),
                        F.lit(None).cast("string").alias("l"))
        .union(pairs_df.select(F.lit("polymarket"), "p_url", "p_label"))
        .dropDuplicates(["e", "u"])
        .repartition(partitions)
        .rdd.map(lambda r: (r[0], r[1], r[2]))
    )
    price_schema = StructType([
        StructField("exchange", StringType()), StructField("url", StringType()),
        StructField("ok", BooleanType()), StructField("error", StringType()),
        StructField("market_id", StringType()),
        StructField("yes_ask", DoubleType()), StructField("no_ask", DoubleType()),
        StructField("is_open", BooleanType()),
    ])
    prices = spark.createDataFrame(
        requests_rdd.mapPartitions(lambda rows: fetch_partition(rows, workers, timeout, retries))
        .map(lambda d: Row(**d)),
        price_schema,
    ).cache()

    def side(exchange, prefix):
        return prices.where(F.col("exchange") == exchange).select(
            F.col("url").alias(f"{prefix}_url"),
            *[F.col(c).alias(f"{prefix}_{c}")
              for c in ("market_id", "yes_ask", "no_ask", "is_open", "error")],
        )

    joined = (pairs_df
              .join(side("kalshi", "k"), "k_url", "left")
              .join(side("polymarket", "p"), "p_url", "left"))

    combined = joined.orderBy(F.desc("embedding_similarity"), "k_contract_id", "p_contract_id")

    results = []
    for r in combined.collect():
        results.append({
            "event_key": r.event_key,
            "rank": r.rank,
            "embedding_similarity": r.embedding_similarity,
            "kalshi": {"contract_id": r.k_contract_id, "market_id": r.k_market_id,
                       "title": r.k_title, "yes_ask": r.k_yes_ask, "no_ask": r.k_no_ask,
                       "is_open": r.k_is_open, "url": r.k_url, "error": r.k_error},
            "polymarket": {"contract_id": r.p_contract_id, "market_id": r.p_market_id,
                           "title": r.p_title, "yes_ask": r.p_yes_ask, "no_ask": r.p_no_ask,
                           "is_open": r.p_is_open, "url": r.p_url, "error": r.p_error},
        })
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidates", required=True,
                        help="Ranking output as a file path, the JSON text itself, "
                             "or '-' to read stdin")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--url-field", default="source_url",
                        help="Contract field holding the API URL to GET")
    parser.add_argument("--workers", type=int, default=8, help="Threads per Spark partition")
    parser.add_argument("--partitions", type=int, default=4)
    parser.add_argument("--timeout", type=float, default=15.0)
    parser.add_argument("--retries", type=int, default=2)
    args = parser.parse_args()

    if args.candidates == "-":
        raw = sys.stdin.read()
    elif args.candidates.lstrip().startswith("{"):  # the JSON text itself
        raw = args.candidates
    else:
        if args.output.resolve() == Path(args.candidates).resolve():
            parser.error("Output must not overwrite the input file")
        raw = Path(args.candidates).read_text(encoding="utf-8")
    if not raw.strip():
        parser.error("No candidate JSON received")
    source = json.loads(raw)
    candidates = source["candidates"]
    if not candidates:
        parser.error("Input contains no candidates")
    missing = [i for i, c in enumerate(candidates)
               if not c["kalshi"].get(args.url_field) or not c["polymarket"].get(args.url_field)]
    if missing:
        parser.error(f"{len(missing)} candidates lack '{args.url_field}' (first index: {missing[0]})")

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("Combine contract prices").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        results = combine(spark, candidates, args.url_field, args.workers, args.timeout,
                          args.retries, args.partitions)
    finally:
        spark.stop()

    output = {"embedding_model": source.get("embedding_model"), "pairs": results}
    args.output.write_text(json.dumps(output, indent=2) + "\n", encoding="utf-8")
    print(f"Saved {len(results)} priced pairs to {args.output}", file=sys.stderr)


if __name__ == "__main__":
    main()
