"""Fetch and rank contracts for a selected shared event."""

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

from kafka_matches import publish_matches
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, DoubleType, StringType, StructField, StructType
from sentence_transformers import SentenceTransformer

KALSHI_API = "https://external-api.kalshi.com/trade-api/v2"
POLYMARKET_API = "https://gamma-api.polymarket.com"
EMBEDDING_MODEL = "sentence-transformers/all-MiniLM-L6-v2"
TOP_MATCHES = 10
MATCHES_PER_CONTRACT = 1


def get_json(url, **params):
    """Read public API JSON, retrying temporary failures."""
    if params:
        url = f"{url}?{urlencode(params)}"
    for attempt in range(3):
        request = Request(
            url,
            headers={
                "Accept": "application/json",
                "User-Agent": "big-data-final-project/1.0",
            },
        )
        try:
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
            delay = (
                max(2**attempt, int(retry_after))
                if retry_after.isdigit()
                else 2**attempt
            )
            time.sleep(delay)


CONTRACT_FIELDS = [
    "exchange",
    "event_key",
    "event_id",
    "contract_id",
    "no_token_id",
    "outcome",
    "event_title",
    "title",
    "yes_label",
    "outcome_label",
    "rules",
    "close_time",
    "source_url",
]
CONTRACT_SCHEMA = (
    ", ".join(f"{field} STRING" for field in CONTRACT_FIELDS) + ", fetched_at TIMESTAMP"
)


def json_list(value):
    """Handle API lists returned either as arrays or JSON strings."""
    return json.loads(value) if isinstance(value, str) else (value or [])


def contract_records(kalshi_event, polymarket_event, event_key, selected_event):
    """Normalize active binary markets without losing rules or token IDs."""
    kalshi_event_id = selected_event["kalshi_event_ticker"]
    polymarket_event_id = selected_event["polymarket_event_slug"]
    outcome_aliases = selected_event.get("outcome_aliases", {})
    kalshi, polymarket = {}, {}
    for market in kalshi_event.get("markets", []):
        if market.get("status") != "active" or market.get("market_type") != "binary":
            continue
        ticker = market["ticker"]
        label = market.get("yes_sub_title")
        kalshi[ticker] = {
            "exchange": "kalshi",
            "event_key": event_key,
            "event_id": kalshi_event_id,
            "contract_id": ticker,
            "no_token_id": None,
            "outcome": "YES",
            "event_title": kalshi_event["title"],
            "title": market["title"],
            "yes_label": label,
            "outcome_label": outcome_aliases.get(label, label),
            "rules": " ".join(
                filter(
                    None, [market.get("rules_primary"), market.get("rules_secondary")]
                )
            ),
            "close_time": market.get("close_time"),
            "source_url": f"{KALSHI_API}/markets/{ticker}",
        }
    for market in polymarket_event.get("markets", []):
        if market.get("closed") or not market.get("acceptingOrders"):
            continue
        outcomes = [
            str(value).casefold() for value in json_list(market.get("outcomes"))
        ]
        tokens = json_list(market.get("clobTokenIds"))
        if len(tokens) != 2 or len(outcomes) != 2 or set(outcomes) != {"yes", "no"}:
            continue
        yes_token, no_token = (
            str(tokens[outcomes.index("yes")]),
            str(tokens[outcomes.index("no")]),
        )
        label = market.get("groupItemTitle")
        polymarket[yes_token] = {
            "exchange": "polymarket",
            "event_key": event_key,
            "event_id": polymarket_event_id,
            "contract_id": yes_token,
            "no_token_id": no_token,
            "outcome": "YES",
            "event_title": polymarket_event["title"],
            "title": market["question"],
            "yes_label": label,
            "outcome_label": outcome_aliases.get(label, label),
            "rules": market.get("description"),
            "close_time": market.get("endDate"),
            "source_url": f"https://polymarket.com/event/{polymarket_event_id}/{market['slug']}",
        }
    return list(kalshi.values()), list(polymarket.values())


def contract_text(row):
    """Build the event, question and outcome text used for matching."""
    return "\n".join(
        [
            f"Event: {row['event_title'] or ''}",
            f"Question: {row['title'] or ''}",
            f"YES outcome: {row['outcome_label'] or ''}",
        ]
    )


def embed_contracts(frame, model, model_name):
    """Generate one normalized embedding per contract."""
    rows = frame.orderBy("contract_id").collect()
    schema = StructType(
        list(frame.schema.fields)
        + [
            StructField("embedding", ArrayType(DoubleType()), nullable=False),
            StructField("embedding_model", StringType(), nullable=False),
        ]
    )
    if not rows:
        return frame.sparkSession.createDataFrame([], schema)
    vectors = model.encode(
        [contract_text(row) for row in rows],
        normalize_embeddings=True,
        convert_to_numpy=True,
        show_progress_bar=True,
    )
    if len(vectors) != len(rows):
        raise ValueError("Expected one embedding per contract")
    return frame.sparkSession.createDataFrame(
        [
            (*row, [float(value) for value in vector], model_name)
            for row, vector in zip(rows, vectors)
        ],
        schema,
    )


def score_contract_pairs(kalshi_embeddings, polymarket_embeddings):
    """Compare all cross-exchange contracts using cosine similarity."""

    def features(frame, prefix):
        return frame.select(
            *[
                F.col(field).alias(f"{prefix}_{field}")
                for field in CONTRACT_FIELDS + ["embedding"]
            ]
        )

    pairs = features(kalshi_embeddings, "kalshi").crossJoin(
        features(polymarket_embeddings, "polymarket")
    )

    def normalize(column):
        return F.regexp_replace(
            F.lower(F.coalesce(F.col(column), F.lit(""))), r"[^\p{L}\p{N}]", ""
        )

    kalshi_label = normalize("kalshi_outcome_label")
    polymarket_label = normalize("polymarket_outcome_label")
    return (
        pairs.withColumn(
            "cosine_similarity",
            F.expr(
                "aggregate(zip_with(kalshi_embedding, polymarket_embedding, (a, b) -> a * b), "
                "cast(0 as double), (total, value) -> total + value)"
            ),
        )
        .drop("kalshi_embedding", "polymarket_embedding")
        .withColumn(
            "same_outcome_label",
            (kalshi_label != "") & (kalshi_label == polymarket_label),
        )
        .withColumn(
            "match_id",
            F.sha2(
                F.to_json(F.struct("kalshi_contract_id", "polymarket_contract_id")), 256
            ),
        )
        .withColumn("embedding_model", F.lit(EMBEDDING_MODEL))
        .withColumn("status", F.lit("needs_review"))
    )


def fetch_event_markets(selected_event):
    """Use the selected exchange event IDs to fetch their child markets."""
    kalshi_event_id = selected_event["kalshi_event_ticker"]
    polymarket_event_id = selected_event["polymarket_event_slug"]
    kalshi_event = get_json(
        f"{KALSHI_API}/events/{quote(kalshi_event_id, safe='')}",
        with_nested_markets="true",
    )["event"]
    polymarket_event = get_json(
        f"{POLYMARKET_API}/events/slug/{quote(polymarket_event_id, safe='')}"
    )
    print(f"Kalshi returned {len(kalshi_event.get('markets', []))} markets")
    print(f"Polymarket returned {len(polymarket_event.get('markets', []))} markets")

    return kalshi_event, polymarket_event


def rank_contract_pairs(contract_pair_scores_df):
    """Keep the overall top ten and the best counterpart per Kalshi contract."""
    assert TOP_MATCHES > 0 and MATCHES_PER_CONTRACT > 0
    order = [
        F.desc("cosine_similarity"),
        "kalshi_contract_id",
        "polymarket_contract_id",
    ]
    top_matches_df = contract_pair_scores_df.orderBy(*order).limit(TOP_MATCHES)
    window = Window.partitionBy("kalshi_contract_id").orderBy(
        F.desc("cosine_similarity"), "polymarket_contract_id"
    )
    best_matches_df = contract_pair_scores_df.withColumn(
        "rank", F.row_number().over(window)
    ).filter(F.col("rank") <= MATCHES_PER_CONTRACT)

    return top_matches_df, best_matches_df


def run(args):
    # Spark workers must use the same Python environment as this script.
    """Fetch markets, rank pairs, save a backup and publish matches."""
    os.environ["PYSPARK_PYTHON"] = sys.executable
    print(f"Spark Python: {sys.executable}")

    spark = (
        SparkSession.builder.master("local[2]")
        .appName("Contract matching")
        .config("spark.python.worker.faulthandler.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    # Select the event

    backup_root = Path(__file__).resolve().parents[1]
    event_key = args.event_key
    sections = json.loads(
        (backup_root / "initial code/contract_matching/discovery/sections.json").read_text()
    )
    selected_event = sections[event_key]
    kalshi_event_id = selected_event["kalshi_event_ticker"]
    polymarket_event_id = selected_event["polymarket_event_slug"]

    print(f"Event: {selected_event['title']}")
    print(f"Kalshi: {kalshi_event_id}")
    print(f"Polymarket: {polymarket_event_id}")

    # Fetch all markets under the selected events

    kalshi_event, polymarket_event = fetch_event_markets(selected_event)
    fetched_at = datetime.now(timezone.utc)

    # Create separate contract DataFrames

    kalshi_records, polymarket_records = contract_records(
        kalshi_event, polymarket_event, event_key, selected_event
    )
    kalshi_contracts_df = spark.createDataFrame(
        [
            tuple(row.get(field) for field in CONTRACT_FIELDS) + (fetched_at,)
            for row in kalshi_records
        ],
        CONTRACT_SCHEMA,
    )
    polymarket_contracts_df = spark.createDataFrame(
        [
            tuple(row.get(field) for field in CONTRACT_FIELDS) + (fetched_at,)
            for row in polymarket_records
        ],
        CONTRACT_SCHEMA,
    )
    for name, frame in (
        ("Kalshi", kalshi_contracts_df),
        ("Polymarket", polymarket_contracts_df),
    ):
        print(f"{name}: {frame.count()} active binary contracts")
        frame.select("contract_id", "yes_label", "title").show(10, truncate=False)

    # Encode contract text

    embedding_model = SentenceTransformer(EMBEDDING_MODEL)
    kalshi_embeddings_df = embed_contracts(
        kalshi_contracts_df, embedding_model, EMBEDDING_MODEL
    )
    polymarket_embeddings_df = embed_contracts(
        polymarket_contracts_df, embedding_model, EMBEDDING_MODEL
    )

    # Cross-join and score every contract pairing

    contract_pair_scores_df = score_contract_pairs(
        kalshi_embeddings_df, polymarket_embeddings_df
    )
    expected_pairs = len(kalshi_records) * len(polymarket_records)
    actual_pairs = contract_pair_scores_df.count()
    assert actual_pairs == expected_pairs
    print(f"Scored {actual_pairs:,} pairs within {event_key}")

    # Inspect the strongest matches

    top_matches_df, best_matches_df = rank_contract_pairs(contract_pair_scores_df)

    print("Highest-scoring pairs overall:")
    top_matches_df.select(
        "kalshi_yes_label",
        "polymarket_yes_label",
        F.round("cosine_similarity", 4).alias("cosine_similarity"),
        "same_outcome_label",
        "status",
    ).show(TOP_MATCHES, truncate=False)

    print(f"Best counterpart per Kalshi contract above {args.min_similarity}:")
    best_matches_df.filter(F.col("cosine_similarity") > args.min_similarity).select(
        "kalshi_title",
        "kalshi_yes_label",
        "polymarket_title",
        "polymarket_yes_label",
        "cosine_similarity",
        "rank",
        "status",
        "kalshi_contract_id",
        "polymarket_contract_id",
    ).orderBy("cosine_similarity", ascending=False).show(100, truncate=False)

    # Review settlement wording

    top_matches_df.select(
        "kalshi_yes_label",
        "polymarket_yes_label",
        "kalshi_rules",
        "polymarket_rules",
        "kalshi_close_time",
        "polymarket_close_time",
        "kalshi_source_url",
        "polymarket_source_url",
    ).show(1, truncate=False)

    # Export matches for quotes

    # Keep a Parquet backup, then send the selection to quotes.py through Kafka.
    quote_matches_path = args.matches_path
    quote_matches = best_matches_df.filter(
        F.col("cosine_similarity") > args.min_similarity
    ).withColumn("exported_at", F.lit(datetime.now(timezone.utc)))
    quote_matches.write.mode("overwrite").parquet(str(quote_matches_path))
    matches = [row.asDict(recursive=True) for row in quote_matches.collect()]
    print(f"Saved {len(matches)} pairs to {quote_matches_path}")
    publish_matches(args.broker, args.matches_topic, event_key, matches)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--matches-path",
        type=Path,
        default=Path(__file__).resolve().parent / "data/quote_matches.parquet",
    )
    parser.add_argument("--min-similarity", type=float, default=0.9)
    parser.add_argument("--broker", default="localhost:9092")
    parser.add_argument("--matches-topic", default="matched-contracts")
    parser.add_argument(
        "--event-key",
        required=True,
        help="Event key in Backups/initial code/contract_matching/discovery/sections.json",
    )
    args = parser.parse_args()
    if not -1 <= args.min_similarity <= 1:
        parser.error("--min-similarity must be between -1 and 1")
    from pyspark.sql import SparkSession

    try:
        run(args)
    finally:
        session = SparkSession.getActiveSession()
        if session is not None:
            session.stop()


if __name__ == "__main__":
    main()
