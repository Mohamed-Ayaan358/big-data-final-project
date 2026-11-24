"""Fetch matched YES quotes and screen both directions for potential arbitrage."""


import json
import os
import sys
import time
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType
)


# Match input, spread allowance, and quote freshness limits
REPO_ROOT = Path(__file__).resolve().parents[2]
MATCHES_PATH = REPO_ROOT / "Cleanup" / "data" / "quote_matches.parquet"
MIN_SIMILARITY = 0.9
# Optional combined fee/slippage allowance in dollars per matched contract pair.
# Zero means gross results, not fee-adjusted profit.
COST_BUFFER = 0.0
MAX_FETCH_AGE_SECONDS = 120
MAX_PAIR_FETCH_GAP_SECONDS = 30
KALSHI_API = "https://external-api.kalshi.com/trade-api/v2"
POLYMARKET_CLOB = "https://clob.polymarket.com"



MARKET_MATCH_SCHEMA = StructType([
    StructField("kalshi_event_id", StringType()),
    StructField("kalshi_contract_id", StringType()),
    StructField("kalshi_title", StringType()),
    StructField("kalshi_yes_label", StringType()),
    StructField("kalshi_no_token_id", StringType()),
    StructField("polymarket_event_id", StringType()),
    StructField("polymarket_contract_id", StringType()),
    StructField("polymarket_title", StringType()),
    StructField("polymarket_yes_label", StringType()),
    StructField("polymarket_no_token_id", StringType()),
    StructField("cosine_similarity", DoubleType()),
    StructField("rank", IntegerType()),
    StructField("match_id", StringType()),
    StructField("status", StringType())
])


def read_market_matches(spark):
    kafka_df = (
        spark.read
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", "matched-markets")
        .option("startingOffsets", "earliest")
        .load()
    )

    markets_df = (
        kafka_df
        .select(
            "partition",
            "offset",
            F.from_json(
                F.col("value").cast("string"),
                MARKET_MATCH_SCHEMA
            ).alias("data")
        )
        .select("partition", "offset", "data.*")
    )

    if markets_df.limit(1).count() == 0:
        raise ValueError("No market matches found in Kafka")

    return markets_df

# Public quote requests and exchange-specific order book normalization
def get_json(url, **params):
    if params:
        url += "?" + urlencode(params)
    for attempt in range(3):
        try:
            request = Request(url, headers={"Accept": "application/json",
                                           "User-Agent": "big-data-final-project/1.0"})
            with urlopen(request, timeout=15) as response:
                return json.load(response)
        except (HTTPError, URLError, TimeoutError) as error:
            retryable = not isinstance(error, HTTPError) or error.code in {429, 500, 502, 503, 504}
            if not retryable or attempt == 2:
                raise
            retry_after = error.headers.get("Retry-After", "") if isinstance(error, HTTPError) else ""
            time.sleep(max(2 ** attempt, int(retry_after)) if retry_after.isdigit() else 2 ** attempt)


def number(value):
    if value is None:
        return None
    result = Decimal(str(value))
    if not result.is_finite():
        raise ValueError("Non-finite quote value")
    return result


def kalshi_yes(payload, contract_id):
    market = payload["market"]
    if market["ticker"] != contract_id or market.get("status") != "active":
        raise ValueError("Unexpected ticker or inactive Kalshi market")
    result = {}
    for side in ("bid", "ask"):
        price = number(market.get(f"yes_{side}_dollars"))
        size = number(market.get(f"yes_{side}_size_fp"))
        if price is not None and not 0 <= price <= 1:
            raise ValueError("Price outside [0, 1]")
        available = size is not None and size > 0 and price is not None
        result[side] = float(price) if available else None
        result[side + "_size"] = float(size) if available else None
    result["exchange_timestamp"] = None  # Metadata updated_time is not quote time.
    return result


def polymarket_yes(book, contract_id):
    if str(book["asset_id"]) != contract_id:
        raise ValueError("Unexpected Polymarket token")
    result = {}
    for side, levels in (("bid", book["bids"]), ("ask", book["asks"])):
        valid = []
        for level in levels:
            price, size = number(level["price"]), number(level["size"])
            if price is None or size is None or not 0 <= price <= 1:
                raise ValueError("Invalid order-book level")
            if size > 0:
                valid.append((price, size))
        best = (max if side == "bid" else min)(p for p, _ in valid) if valid else None
        result[side] = float(best) if best is not None else None
        result[side + "_size"] = float(sum(s for p, s in valid if p == best)) if valid else None
    timestamp = book.get("timestamp")
    result["exchange_timestamp"] = (datetime.fromtimestamp(int(timestamp) / 1000, timezone.utc)
                                    if timestamp else None)
    return result


def fetch_yes(exchange, contract_id):
    result = dict(exchange=exchange, contract_id=contract_id, bid=None, ask=None,
                  bid_size=None, ask_size=None, exchange_timestamp=None, error=None)
    try:
        if exchange == "kalshi":
            payload = get_json(f"{KALSHI_API}/markets/{quote(contract_id, safe='')}")
            result.update(kalshi_yes(payload, contract_id))
        else:
            payload = get_json(f"{POLYMARKET_CLOB}/book", token_id=contract_id)
            result.update(polymarket_yes(payload, contract_id))
        if result["bid"] is not None and result["ask"] is not None and result["bid"] > result["ask"]:
            raise ValueError("Crossed quote snapshot")
    except (HTTPError, URLError, TimeoutError, ValueError, KeyError, TypeError, InvalidOperation) as error:
        result.update(bid=None, ask=None, bid_size=None, ask_size=None,
                      error=f"{type(error).__name__}: {error}")
    result["fetched_at"] = datetime.now(timezone.utc)
    return result


# Compare one YES/NO direction using the same cached snapshots for every match
def directional_record(match, buy_yes_exchange, buy_no_exchange, now, quote_cache):
    buy = quote_cache[(buy_yes_exchange, str(match[f"{buy_yes_exchange}_contract_id"]))]
    no_quote = quote_cache[(buy_no_exchange, str(match[f"{buy_no_exchange}_contract_id"]))]
    ask = buy["ask"]
    # A YES bid implies the opposite side's NO ask and available size.
    no_ask = 1.0 - no_quote["bid"] if no_quote["bid"] is not None else None
    total_cost = ask + no_ask if ask is not None and no_ask is not None else None
    spread = 1.0 - total_cost if total_cost is not None else None
    size = min(buy["ask_size"], no_quote["bid_size"]) if spread is not None else None
    gap = abs((buy["fetched_at"] - no_quote["fetched_at"]).total_seconds())
    age = max((now - q["fetched_at"]).total_seconds() for q in (buy, no_quote))
    book_ages = [(now - q["exchange_timestamp"]).total_seconds() for q in (buy, no_quote)
                 if q["exchange_timestamp"] is not None]
    # Check local fetch times and any exchange-provided book timestamp.
    recent = (age <= MAX_FETCH_AGE_SECONDS and gap <= MAX_PAIR_FETCH_GAP_SECONDS
              and all(0 <= a <= MAX_FETCH_AGE_SECONDS for a in book_ages))
    adjusted = spread - COST_BUFFER if spread is not None else None
    return {
        "match_id": match["match_id"], "kalshi_title": match.get("kalshi_title"),
        "kalshi_yes_label": match.get("kalshi_yes_label"),
        "polymarket_title": match.get("polymarket_title"),
        "polymarket_yes_label": match.get("polymarket_yes_label"),
        "cosine_similarity": float(match["cosine_similarity"]),
        "match_status": match.get("status", "needs_review"),
        "buy_yes_exchange": buy_yes_exchange, "buy_no_exchange": buy_no_exchange,
        "buy_yes_ask": ask, "buy_no_ask": no_ask, "total_cost": total_cost,
        "no_quote_is_implied": True, "gross_spread": spread,
        "spread_after_buffer": adjusted, "top_size": size,
        "gross_profit_at_top_size": spread * size if spread is not None else None,
        "fetch_gap_seconds": gap, "max_fetch_age_seconds": age,
        "recent_snapshot": recent,
        "is_candidate": bool(adjusted is not None and adjusted > 0 and size > 0 and recent),
        "quote_error": "; ".join(q["error"] for q in (buy, no_quote) if q["error"]) or None,
    }



def main():
    assert COST_BUFFER >= 0

    # Use this interpreter for Spark workers and UTC for session timestamps.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("Market Arbitrage")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0"
    )
    .config("spark.python.worker.faulthandler.enabled", "true")
    .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    try:
        # 1. Load market matches from Kafka above the similarity threshold before requesting quotes.
        matches_df = read_market_matches(spark).filter(
            F.col("cosine_similarity") > MIN_SIMILARITY
        )

        # HTTP calls run in Python on the driver; collect only the selected pairs.
        matches = [row.asDict(recursive=True) for row in matches_df.orderBy(F.desc("cosine_similarity")).collect()]
        if not matches:
            raise ValueError("No matches above the threshold. Review the market matches in Kafka.")
        for match in matches:
            for field in ("match_id", "kalshi_contract_id", "polymarket_contract_id"):
                if not match.get(field):
                    raise ValueError(f"Match missing {field}")
        print(f"Loaded {len(matches)} pairs from Kafka")

        # 2. Fetch each unique YES quote once and display failures alongside the snapshots.
        quote_cache = {}
        for match in matches:
            for exchange in ("kalshi", "polymarket"):
                contract_id = str(match[f"{exchange}_contract_id"])
                key = (exchange, contract_id)
                if key not in quote_cache:
                    quote_cache[key] = fetch_yes(exchange, contract_id)
                    time.sleep(0.1)
        QUOTE_SCHEMA = """exchange STRING, contract_id STRING, bid DOUBLE, ask DOUBLE,
            bid_size DOUBLE, ask_size DOUBLE, exchange_timestamp TIMESTAMP, error STRING, fetched_at TIMESTAMP"""
        quotes_df = spark.createDataFrame(list(quote_cache.values()), QUOTE_SCHEMA)
        quotes_df.orderBy("exchange", "contract_id").show(100, truncate=False)
        print("Failed requests:")
        quotes_df.filter(F.col("error").isNotNull()).show(100, truncate=False)

        # 3. Score both YES/NO directions, then show candidates that pass timing and size checks.
        # A positive spread is a candidate for settlement and fee review.
        checked_at = datetime.now(timezone.utc)
        comparisons = [
            directional_record(match, yes_exchange, no_exchange, checked_at, quote_cache)
            for match in matches
            for yes_exchange, no_exchange in (("kalshi", "polymarket"), ("polymarket", "kalshi"))
        ]
        
        COMPARISON_SCHEMA = """match_id STRING, kalshi_title STRING, kalshi_yes_label STRING,
            polymarket_title STRING, polymarket_yes_label STRING,
            cosine_similarity DOUBLE, match_status STRING, buy_yes_exchange STRING, buy_no_exchange STRING,
            buy_yes_ask DOUBLE, buy_no_ask DOUBLE, total_cost DOUBLE, no_quote_is_implied BOOLEAN,
            gross_spread DOUBLE, spread_after_buffer DOUBLE,
            top_size DOUBLE, gross_profit_at_top_size DOUBLE, fetch_gap_seconds DOUBLE,
            max_fetch_age_seconds DOUBLE, recent_snapshot BOOLEAN, is_candidate BOOLEAN, quote_error STRING"""


        arbitrage_df = spark.createDataFrame(comparisons, COMPARISON_SCHEMA)

        opportunities_df = (
            arbitrage_df
            .filter(F.col("is_candidate"))
            .orderBy(F.desc("spread_after_buffer"))
        )

        # Display all comparisons with relevant columns
        print("All directional comparisons:")
        arbitrage_df.select(
            F.col("kalshi_title").alias("Kalshi Title"),
            F.col("polymarket_title").alias("Polymarket Title"),
            F.col("buy_yes_exchange").alias("Buy YES"),
            F.round("buy_yes_ask", 4).alias("YES Price"),
            F.col("buy_no_exchange").alias("Buy NO"),
            F.round("buy_no_ask", 4).alias("NO Price"),
            F.round("gross_spread", 4).alias("Spread")
        ).orderBy(
            F.desc_nulls_last("Spread")
        ).show(100, truncate=False)

        # Display only potential arbitrage opportunities
        print("Potential arbitrage opportunities:")
        opportunities_df.select(
            F.col("kalshi_title").alias("Kalshi Title"),
            F.col("polymarket_title").alias("Polymarket Title"),
            F.col("buy_yes_exchange").alias("Buy YES"),
            F.round("buy_yes_ask", 4).alias("YES Price"),
            F.col("buy_no_exchange").alias("Buy NO"),
            F.round("buy_no_ask", 4).alias("NO Price"),
            F.round("gross_spread", 4).alias("Spread")
        ).show(100, truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()

