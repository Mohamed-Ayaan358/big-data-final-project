"""Consume matched contracts from Kafka, fetch YES prices, and compare both directions."""

import argparse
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

COST_BUFFER = 0.0
MAX_FETCH_AGE_SECONDS = 120
MAX_PAIR_FETCH_GAP_SECONDS = 30
KALSHI_API = "https://external-api.kalshi.com/trade-api/v2"
POLYMARKET_CLOB = "https://clob.polymarket.com"


def get_json(url, **params):
    """Read public API JSON, retrying temporary failures."""
    if params:
        url += "?" + urlencode(params)
    for attempt in range(3):
        try:
            request = Request(
                url,
                headers={
                    "Accept": "application/json",
                    "User-Agent": "big-data-final-project/1.0",
                },
            )
            with urlopen(request, timeout=15) as response:
                return json.load(response)
        except (HTTPError, URLError, TimeoutError) as error:
            retryable = not isinstance(error, HTTPError) or error.code in {
                429,
                500,
                502,
                503,
                504,
            }
            if not retryable or attempt == 2:
                raise
            retry_after = (
                error.headers.get("Retry-After", "")
                if isinstance(error, HTTPError)
                else ""
            )
            time.sleep(
                max(2**attempt, int(retry_after))
                if retry_after.isdigit()
                else 2**attempt
            )


def number(value):
    """Parse a finite decimal without rounding the API value."""
    if value is None:
        return None
    result = Decimal(str(value))
    if not result.is_finite():
        raise ValueError("Non-finite quote value")
    return result


def kalshi_yes(payload, contract_id):
    """Extract available YES bids, asks and sizes from a Kalshi market."""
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
    """Find the best YES bid and ask from the full returned order book."""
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
        result[side + "_size"] = (
            float(sum(s for p, s in valid if p == best)) if valid else None
        )
    timestamp = book.get("timestamp")
    result["exchange_timestamp"] = (
        datetime.fromtimestamp(int(timestamp) / 1000, timezone.utc)
        if timestamp
        else None
    )
    return result


def fetch_yes(exchange, contract_id):
    """Fetch one quote and record any request or validation error."""
    result = dict(
        exchange=exchange,
        contract_id=contract_id,
        bid=None,
        ask=None,
        bid_size=None,
        ask_size=None,
        exchange_timestamp=None,
        error=None,
    )
    try:
        if exchange == "kalshi":
            payload = get_json(f"{KALSHI_API}/markets/{quote(contract_id, safe='')}")
            result.update(kalshi_yes(payload, contract_id))
        else:
            payload = get_json(f"{POLYMARKET_CLOB}/book", token_id=contract_id)
            result.update(polymarket_yes(payload, contract_id))
        if (
            result["bid"] is not None
            and result["ask"] is not None
            and result["bid"] > result["ask"]
        ):
            raise ValueError("Crossed quote snapshot")
    except (
        HTTPError,
        URLError,
        TimeoutError,
        ValueError,
        KeyError,
        TypeError,
        InvalidOperation,
    ) as error:
        result.update(
            bid=None,
            ask=None,
            bid_size=None,
            ask_size=None,
            error=f"{type(error).__name__}: {error}",
        )
    result["fetched_at"] = datetime.now(timezone.utc)
    return result


QUOTE_SCHEMA = """exchange STRING, contract_id STRING, bid DOUBLE, ask DOUBLE,
    bid_size DOUBLE, ask_size DOUBLE, exchange_timestamp TIMESTAMP, error STRING, fetched_at TIMESTAMP"""


def directional_record(match, buy_yes_exchange, buy_no_exchange, now, quote_cache):
    """Calculate buying YES here and implied NO on the other exchange."""
    buy = quote_cache[(buy_yes_exchange, str(match[f"{buy_yes_exchange}_contract_id"]))]
    no_quote = quote_cache[
        (buy_no_exchange, str(match[f"{buy_no_exchange}_contract_id"]))
    ]
    ask = buy["ask"]
    no_ask = 1.0 - no_quote["bid"] if no_quote["bid"] is not None else None
    total_cost = ask + no_ask if ask is not None and no_ask is not None else None
    spread = 1.0 - total_cost if total_cost is not None else None
    size = min(buy["ask_size"], no_quote["bid_size"]) if spread is not None else None
    gap = abs((buy["fetched_at"] - no_quote["fetched_at"]).total_seconds())
    age = max((now - q["fetched_at"]).total_seconds() for q in (buy, no_quote))
    book_ages = [
        (now - q["exchange_timestamp"]).total_seconds()
        for q in (buy, no_quote)
        if q["exchange_timestamp"] is not None
    ]
    recent = (
        age <= MAX_FETCH_AGE_SECONDS
        and gap <= MAX_PAIR_FETCH_GAP_SECONDS
        and all(0 <= a <= MAX_FETCH_AGE_SECONDS for a in book_ages)
    )
    adjusted = spread - COST_BUFFER if spread is not None else None
    return {
        "match_id": match["match_id"],
        "kalshi_title": match.get("kalshi_title"),
        "kalshi_yes_label": match.get("kalshi_yes_label"),
        "polymarket_title": match.get("polymarket_title"),
        "polymarket_yes_label": match.get("polymarket_yes_label"),
        "cosine_similarity": float(match["cosine_similarity"]),
        "match_status": match.get("status", "needs_review"),
        "buy_yes_exchange": buy_yes_exchange,
        "buy_no_exchange": buy_no_exchange,
        "buy_yes_ask": ask,
        "buy_no_ask": no_ask,
        "total_cost": total_cost,
        "no_quote_is_implied": True,
        "gross_spread": spread,
        "spread_after_buffer": adjusted,
        "top_size": size,
        "gross_profit_at_top_size": spread * size if spread is not None else None,
        "fetch_gap_seconds": gap,
        "max_fetch_age_seconds": age,
        "recent_snapshot": recent,
        "is_candidate": bool(
            adjusted is not None and adjusted > 0 and size > 0 and recent
        ),
        "quote_error": "; ".join(q["error"] for q in (buy, no_quote) if q["error"])
        or None,
    }


COMPARISON_SCHEMA = """match_id STRING, kalshi_title STRING, kalshi_yes_label STRING,
    polymarket_title STRING, polymarket_yes_label STRING,
    cosine_similarity DOUBLE, match_status STRING, buy_yes_exchange STRING, buy_no_exchange STRING,
    buy_yes_ask DOUBLE, buy_no_ask DOUBLE, total_cost DOUBLE, no_quote_is_implied BOOLEAN,
    gross_spread DOUBLE, spread_after_buffer DOUBLE,
    top_size DOUBLE, gross_profit_at_top_size DOUBLE, fetch_gap_seconds DOUBLE,
    max_fetch_age_seconds DOUBLE, recent_snapshot BOOLEAN, is_candidate BOOLEAN, quote_error STRING"""


def fetch_unique_quotes(matches):
    """Fetch each exchange/contract once, even when several pairs use it."""
    quote_cache = {}
    for match in matches:
        for exchange in ("kalshi", "polymarket"):
            contract_id = str(match[f"{exchange}_contract_id"])
            key = (exchange, contract_id)
            if key not in quote_cache:
                quote_cache[key] = fetch_yes(exchange, contract_id)
                time.sleep(0.1)
    return quote_cache


def run(args, matches):
    """Fetch unique quotes, publish snapshots and save both price comparisons."""
    os.environ["PYSPARK_PYTHON"] = sys.executable
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("Matched YES quotes")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    # Optional combined fee/slippage allowance in dollars per matched contract pair.
    # Zero means gross results, not fee-adjusted profit.
    assert COST_BUFFER >= 0

    # Kafka supplies the selected pairs; Parquet is no longer the handoff.
    matches = [
        m for m in matches if float(m["cosine_similarity"]) > args.min_similarity
    ]
    if not matches:
        print("This batch has no pairs above the threshold; no quote requests made.")
        return
    print(f"Fetching quotes for {len(matches)} pairs received from Kafka")

    # Fetch and normalize YES quotes

    quote_cache = fetch_unique_quotes(matches)
    if args.broker:
        from kafka_quotes import publish_quotes

        publish_quotes(args.broker, args.topic, list(quote_cache.values()))

    quotes_df = spark.createDataFrame(list(quote_cache.values()), QUOTE_SCHEMA)
    quotes_df.orderBy("exchange", "contract_id").show(100, truncate=False)
    print("Failed requests:")
    quotes_df.filter(F.col("error").isNotNull()).show(100, truncate=False)

    # Calculate both directions

    checked_at = datetime.now(timezone.utc)
    comparisons = [
        directional_record(m, yes_exchange, no_exchange, checked_at, quote_cache)
        for m in matches
        for yes_exchange, no_exchange in (
            ("kalshi", "polymarket"),
            ("polymarket", "kalshi"),
        )
    ]
    arbitrage_df = spark.createDataFrame(comparisons, COMPARISON_SCHEMA)
    opportunities_df = arbitrage_df.filter(F.col("is_candidate")).orderBy(
        F.desc("spread_after_buffer")
    )
    print("All directional comparisons (USD per contract):")
    arbitrage_df.orderBy(F.desc_nulls_last("gross_spread")).show(100, truncate=False)
    print("Potential arbitrage candidates before actual fees and settlement review:")
    opportunities_df.show(100, truncate=False)
    print(
        f"{opportunities_df.count()} candidate directions found; checked {checked_at.isoformat()}"
    )

    output_path = args.output_path
    quotes_df.write.mode("overwrite").parquet(str(output_path / "quotes.parquet"))
    arbitrage_df.write.mode("overwrite").parquet(
        str(output_path / "comparisons.parquet")
    )
    print(f"Saved quotes and comparisons to {output_path}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--min-similarity", type=float, default=0.9)
    parser.add_argument("--broker", default="localhost:9092")
    parser.add_argument("--matches-topic", default="matched-contracts")
    parser.add_argument("--group", default="cleanup-quote-fetcher")
    parser.add_argument("--wait-seconds", type=float, default=30)
    parser.add_argument("--topic", default="contract-quotes")
    parser.add_argument(
        "--output-path",
        type=Path,
        default=Path(__file__).resolve().parent / "data/latest-quotes",
    )
    args = parser.parse_args()
    if not -1 <= args.min_similarity <= 1:
        parser.error("--min-similarity must be between -1 and 1")
    if args.wait_seconds <= 0:
        parser.error("--wait-seconds must be positive")
    from kafka_matches import receive_matches
    from pyspark.sql import SparkSession

    try:
        with receive_matches(
            args.broker, args.matches_topic, args.group, args.wait_seconds
        ) as batch:
            print(f"Received event {batch['event_key']}")
            run(args, batch["matches"])
    finally:
        session = SparkSession.getActiveSession()
        if session is not None:
            session.stop()


if __name__ == "__main__":
    main()
