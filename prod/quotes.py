"""Fetch one REST snapshot at startup; live_quotes.py handles WebSocket updates."""

import json
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

from helpers.kafka import (
    create_consumer,
    json_dataframe,
    publish_records,
    read_records,
)
from helpers.market_links import prepare_trade_links
from helpers.matching import compatible_outcomes
from helpers.sections import pair_section, section_index
from helpers.live_quotes import (
    load_pairs,
    save_json,
    quote_check_time,
    quote_is_current,
)
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from settings import (
    LOG_TIMEZONE,
    QUOTE_WORKERS,
    REQUEST_INTERVAL,
    SPARK_SHUFFLE_PARTITIONS,
    stage_settings,
)

# Match input, spread allowance, and quote freshness limits
# Optional combined fee/slippage allowance in dollars per matched contract pair.
# Zero means gross results, not fee-adjusted profit.
COST_BUFFER = 0.0
MAX_FETCH_AGE_SECONDS = 120
MAX_PAIR_FETCH_GAP_SECONDS = 30
KALSHI_API = "https://external-api.kalshi.com/trade-api/v2"
POLYMARKET_CLOB = "https://clob.polymarket.com"
POLYMARKET_GAMMA = "https://gamma-api.polymarket.com"


# Public quote requests and exchange-specific order book normalization
def get_json(url, **params):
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
    if value is None:
        return None
    result = Decimal(str(value))
    if not result.is_finite():
        raise ValueError("Non-finite quote value")
    return result


def kalshi_quotes(payload, contract_id):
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
    no_ask = number(market.get("no_ask_dollars"))
    if no_ask is not None and not 0 <= no_ask <= 1:
        raise ValueError("Price outside [0, 1]")
    # Kalshi exposes the matching YES bid quantity as the NO ask quantity.
    no_size = number(market.get("no_ask_size_fp", market.get("yes_bid_size_fp")))
    no_size = float(no_size) if no_size is not None and no_size > 0 else None
    result["no_ask"] = float(no_ask) if no_ask is not None and no_size else None
    result["no_ask_size"] = no_size if result["no_ask"] is not None else None
    result["exchange_timestamp"] = None  # Metadata updated_time is not quote time.
    return result


def polymarket_quote(book, contract_id):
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


def fetch_quote(exchange, contract_id):
    result = dict(
        exchange=exchange,
        contract_id=contract_id,
        bid=None,
        ask=None,
        bid_size=None,
        ask_size=None,
        no_ask=None,
        no_ask_size=None,
        exchange_timestamp=None,
        error=None,
    )
    try:
        if exchange == "kalshi":
            payload = get_json(f"{KALSHI_API}/markets/{quote(contract_id, safe='')}")
            result.update(kalshi_quotes(payload, contract_id))
        else:
            payload = get_json(f"{POLYMARKET_CLOB}/book", token_id=contract_id)
            result.update(polymarket_quote(payload, contract_id))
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
            no_ask=None,
            no_ask_size=None,
            error=f"{type(error).__name__}: {error}",
        )
    result["fetched_at"] = datetime.now(timezone.utc)
    return result


# Compare one YES/NO direction using the same cached snapshots for every match
def directional_record(match, buy_yes_exchange, buy_no_exchange, now, quote_cache):
    buy = quote_cache[(buy_yes_exchange, str(match[f"{buy_yes_exchange}_contract_id"]))]
    if buy_no_exchange == "kalshi":
        no_quote = quote_cache[("kalshi", str(match["kalshi_contract_id"]))]
        no_ask, no_size = no_quote.get("no_ask"), no_quote.get("no_ask_size")
    else:
        no_token = match.get("polymarket_no_token_id")
        no_quote = quote_cache.get(("polymarket", str(no_token)))
        no_ask = no_quote["ask"] if no_quote else None
        no_size = no_quote["ask_size"] if no_quote else None
    ask = buy["ask"]
    total_cost = ask + no_ask if ask is not None and no_ask is not None else None
    spread = 1.0 - total_cost if total_cost is not None else None
    sizes = (buy["ask_size"], no_size)
    size = min(sizes) if all(s is not None and s > 0 for s in sizes) else None
    quotes = (buy, no_quote) if no_quote else (buy,)
    gap = (
        abs((buy["fetched_at"] - no_quote["fetched_at"]).total_seconds())
        if no_quote
        else None
    )
    age = max((now - q["fetched_at"]).total_seconds() for q in quotes)
    uses_websocket_health = len(quotes) == 2 and all(
        q.get("stream_connected") is not None for q in quotes
    )
    health_age = max((now - quote_check_time(q)).total_seconds() for q in quotes)
    # Quiet streamed books remain valid while both connections confirm continuity.
    recent = (
        len(quotes) == 2
        and all(quote_is_current(q, now) for q in quotes)
        and (
            uses_websocket_health
            or gap is not None
            and gap <= MAX_PAIR_FETCH_GAP_SECONDS
        )
    )
    adjusted = spread - COST_BUFFER if spread is not None else None
    return {
        "match_id": match["match_id"],
        "section": match.get("section", "unknown"),
        "kalshi_trade_url": match.get("kalshi_trade_url"),
        "polymarket_trade_url": match.get("polymarket_trade_url"),
        "kalshi_event_id": match.get("kalshi_event_id"),
        "polymarket_event_id": match.get("polymarket_event_id"),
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
        "no_quote_is_implied": False,
        "gross_spread": spread,
        "spread_after_buffer": adjusted,
        "top_size": size,
        "gross_profit_at_top_size": spread * size
        if spread is not None and size is not None
        else None,
        "fetch_gap_seconds": gap,
        "max_fetch_age_seconds": age,
        "recent_snapshot": recent,
        "uses_websocket_health": uses_websocket_health,
        "max_health_age_seconds": health_age if uses_websocket_health else None,
        "is_candidate": bool(
            adjusted is not None
            and adjusted > 0
            and size is not None
            and size > 0
            and recent
        ),
        "quote_error": "; ".join(q["error"] for q in quotes if q["error"])
        or ("Polymarket NO token unavailable" if no_quote is None else None),
    }


def log_quote_fetch(message):
    now = datetime.now(ZoneInfo(LOG_TIMEZONE)).strftime("%Y-%m-%d %H:%M:%S %Z")
    print(f"[QUOTE FETCH] {now} | {message}", flush=True)


def collect_rest_quotes(matches):
    """Fetch one snapshot per contract, keyed by (exchange, contract_id)."""
    # Startup only. Continuous updates come from market_tracker.py over Kafka.
    keys = {}
    for match in matches:
        keys[("kalshi", str(match["kalshi_contract_id"]))] = None
        keys[("polymarket", str(match["polymarket_contract_id"]))] = None
        if match.get("polymarket_no_token_id"):
            keys[("polymarket", str(match["polymarket_no_token_id"]))] = None
    started = time.monotonic()
    log_quote_fetch(f"START: fetching {len(keys)} unique contracts once")
    lock = threading.Lock()
    next_request = [time.monotonic()]

    def fetch_one(key):
        with lock:
            scheduled = max(time.monotonic(), next_request[0])
            next_request[0] = scheduled + REQUEST_INTERVAL
        time.sleep(max(0, scheduled - time.monotonic()))
        return key, fetch_quote(*key)

    try:
        with ThreadPoolExecutor(max_workers=QUOTE_WORKERS) as workers:
            results = dict(workers.map(fetch_one, keys))
    except Exception as error:
        log_quote_fetch(
            f"FAILED: {type(error).__name__}; elapsed {time.monotonic() - started:.1f}s"
        )
        raise
    errors = sum(bool(record.get("error")) for record in results.values())
    log_quote_fetch(
        f"FINISHED: {len(results)} requests completed, {errors} errors; elapsed {time.monotonic() - started:.1f}s"
    )
    return results


def lookup_no_token(yes_token):
    """Resolve a NO token for a legacy match that only stored the YES token."""
    try:
        markets = get_json(f"{POLYMARKET_GAMMA}/markets", clob_token_ids=yes_token)
        for market in markets:
            outcomes = market["outcomes"]
            tokens = market["clobTokenIds"]
            outcomes = json.loads(outcomes) if isinstance(outcomes, str) else outcomes
            tokens = json.loads(tokens) if isinstance(tokens, str) else tokens
            outcomes = [outcome.casefold() for outcome in outcomes]
            if len(tokens) == len(outcomes) == 2 and set(outcomes) == {"yes", "no"}:
                if str(tokens[outcomes.index("yes")]) == yes_token:
                    return str(tokens[outcomes.index("no")])
    except (
        HTTPError,
        URLError,
        TimeoutError,
        KeyError,
        TypeError,
        ValueError,
    ) as error:
        print(f"Polymarket NO token lookup failed for {yes_token}: {error}")
    return None


def process_matches(spark, config, records):
    records = prepare_trade_links(records, config.data_dir, get_json)

    # 1. Load market matches from Kafka above the similarity threshold before requesting quotes.
    matches_df = json_dataframe(spark, records).filter(
        F.col("cosine_similarity") > config.threshold
    )

    # HTTP calls run in Python on the driver; collect only the selected pairs.
    matches = [
        row.asDict(recursive=True)
        for row in matches_df.orderBy(F.desc("cosine_similarity")).collect()
    ]
    if not matches:
        print("No market pairs above the requested threshold; no API calls made")
        return [], {}
    for match in matches:
        for field in ("match_id", "kalshi_contract_id", "polymarket_contract_id"):
            if not match.get(field):
                raise ValueError(f"Match missing {field}")
    print(f"Loaded {len(matches)} pairs from Kafka")

    # 2. Fetch each market ticker or token once at startup.
    quote_cache = collect_rest_quotes(matches)
    compare_quotes(spark, config, matches, quote_cache)
    return matches, quote_cache


def compare_quotes(spark, config, matches, quote_cache):
    """Compare saved snapshots independently of how their prices were collected."""
    global COST_BUFFER
    COST_BUFFER = config.cost_buffer
    QUOTE_SCHEMA = """exchange STRING, contract_id STRING, bid DOUBLE, ask DOUBLE,
        bid_size DOUBLE, ask_size DOUBLE, no_ask DOUBLE, no_ask_size DOUBLE,
        exchange_timestamp TIMESTAMP, error STRING, fetched_at TIMESTAMP,
        stream_connected BOOLEAN, stream_checked_at TIMESTAMP"""
    quotes_df = spark.createDataFrame(list(quote_cache.values()), QUOTE_SCHEMA).cache()
    quotes_df.count()
    if getattr(config, "show_tables", True):
        quotes_df.orderBy("exchange", "contract_id").show(100, truncate=False)
        print("Failed requests:")
        quotes_df.filter(F.col("error").isNotNull()).show(100, truncate=False)

    # 3. Score both YES/NO directions, then show candidates that pass timing and size checks.
    # A positive spread is a candidate for settlement and fee review.
    checked_at = datetime.now(timezone.utc)
    comparisons = [
        directional_record(match, yes_exchange, no_exchange, checked_at, quote_cache)
        for match in matches
        for yes_exchange, no_exchange in (
            ("kalshi", "polymarket"),
            ("polymarket", "kalshi"),
        )
    ]

    COMPARISON_SCHEMA = """match_id STRING, kalshi_trade_url STRING, polymarket_trade_url STRING, section STRING, kalshi_event_id STRING, polymarket_event_id STRING, kalshi_title STRING, kalshi_yes_label STRING,
        polymarket_title STRING, polymarket_yes_label STRING,
        cosine_similarity DOUBLE, match_status STRING, buy_yes_exchange STRING, buy_no_exchange STRING,
        buy_yes_ask DOUBLE, buy_no_ask DOUBLE, total_cost DOUBLE, no_quote_is_implied BOOLEAN,
        gross_spread DOUBLE, spread_after_buffer DOUBLE,
        top_size DOUBLE, gross_profit_at_top_size DOUBLE, fetch_gap_seconds DOUBLE,
        max_fetch_age_seconds DOUBLE, recent_snapshot BOOLEAN, is_candidate BOOLEAN, quote_error STRING,
        uses_websocket_health BOOLEAN, max_health_age_seconds DOUBLE"""

    arbitrage_df = spark.createDataFrame(comparisons, COMPARISON_SCHEMA).cache()
    arbitrage_df.count()

    opportunities_df = arbitrage_df.filter(F.col("is_candidate")).orderBy(
        F.desc("spread_after_buffer")
    )

    if getattr(config, "show_tables", True):
        # Display all comparisons with relevant columns
        print("All directional comparisons:")
        arbitrage_df.select(
            F.col("kalshi_title").alias("Kalshi Title"),
            F.col("polymarket_title").alias("Polymarket Title"),
            F.col("buy_yes_exchange").alias("Buy YES"),
            F.round("buy_yes_ask", 4).alias("YES Price"),
            F.col("buy_no_exchange").alias("Buy NO"),
            F.round("buy_no_ask", 4).alias("NO Price"),
            F.round("gross_spread", 4).alias("Spread"),
        ).orderBy(F.desc_nulls_last("Spread")).show(100, truncate=False)

        # Display only potential arbitrage opportunities
        print("Potential arbitrage opportunities:")
        opportunities_df.select(
            F.col("kalshi_title").alias("Kalshi Title"),
            F.col("polymarket_title").alias("Polymarket Title"),
            F.col("buy_yes_exchange").alias("Buy YES"),
            F.round("buy_yes_ask", 4).alias("YES Price"),
            F.col("buy_no_exchange").alias("Buy NO"),
            F.round("buy_no_ask", 4).alias("NO Price"),
            F.round("gross_spread", 4).alias("Spread"),
        ).show(100, truncate=False)
    else:
        print(
            f"Spark screening: {opportunities_df.count()} potential directions",
            flush=True,
        )
    recorded_at = checked_at.isoformat()
    updates = []
    for record in quote_cache.values():
        updates.append(
            {
                "record_type": "quote",
                "recorded_at": recorded_at,
                "data": record,
                "key": record["exchange"] + ":" + record["contract_id"],
            }
        )
    for record in comparisons:
        updates.append(
            {
                "record_type": "comparison",
                "recorded_at": recorded_at,
                "data": record,
                "key": record["match_id"] + ":" + record["buy_yes_exchange"],
            }
        )
    publish_records(config.broker, config.output_topic, updates, ["key"])


def create_spark():
    os.environ["PYSPARK_PYTHON"] = sys.executable
    spark = (
        SparkSession.builder.config(
            "spark.sql.shuffle.partitions", SPARK_SHUFFLE_PARTITIONS
        )
        .config("spark.python.use.daemon", "false")
        .master("local[2]")
        .appName("Market comparisons")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark


def seed_quotes(spark, config):
    """Read matches, fetch prices once, and save the handoff to the tracker."""
    started = time.monotonic()
    section = os.environ.get("BD_SECTION", "all")
    known = load_pairs(config.data_dir, section)
    consumer = create_consumer(config.broker, config.input_topic, config.group)
    try:
        with read_records(
            config.broker,
            config.input_topic,
            config.group,
            config.idle_seconds,
            config.max_records,
            consumer=consumer,
        ) as records:
            index = section_index(config.data_dir)
            for record in records:
                if compatible_outcomes(record):
                    record["section"] = pair_section(record, index)
                    if section == "all" or record["section"] == section:
                        known[record["match_id"]] = record
            no_tokens = {}
            for pair in known.values():
                if not pair.get("polymarket_no_token_id"):
                    yes_token = str(pair["polymarket_contract_id"])
                    if yes_token not in no_tokens:
                        no_tokens[yes_token] = lookup_no_token(yes_token)
                    pair["polymarket_no_token_id"] = no_tokens[yes_token]
            matches, cache = (
                process_matches(spark, config, list(known.values()))
                if known
                else ([], {})
            )
            # Persist before Kafka commits. The next workers need no repeat REST fetch.
            save_json(
                config.data_dir / "tracked_pairs.json",
                {p["match_id"]: p for p in matches},
            )
            save_json(config.data_dir / "quote_cache.json", list(cache.values()))
            log_quote_fetch(
                f"Startup snapshot finished: {len(matches)} pairs; total stage {time.monotonic() - started:.1f}s. WebSockets take over."
            )
    finally:
        consumer.close()
        spark.catalog.clearCache()


def main():
    config = stage_settings("quotes")
    if not -1 <= config.threshold <= 1 or config.cost_buffer < 0:
        raise ValueError("Invalid threshold or cost buffer")
    spark = create_spark()
    try:
        seed_quotes(spark, config)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
