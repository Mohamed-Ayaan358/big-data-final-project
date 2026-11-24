"""Match active binary contracts within a saved Kalshi and Polymarket event pair."""

import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import ArrayType, DoubleType, StringType, StructField, StructType
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType
)

EVENT_MATCH_SCHEMA = StructType([
    StructField("kalshi_event_id", StringType()),
    StructField("kalshi_title", StringType()),
    StructField("polymarket_event_id", StringType()),
    StructField("polymarket_title", StringType()),
    StructField("cosine_similarity", DoubleType()),
    StructField("review_status", StringType())
])

def read_event_match(spark):
    kafka_df = (
        spark.read
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", "matched-events")
        .option("startingOffsets", "earliest")
        .load()
    )

    events_df = (
        kafka_df
        .select(
            "partition",
            "offset",
            F.from_json(
                F.col("value").cast("string"),
                EVENT_MATCH_SCHEMA
            ).alias("data")
        )
        .select("partition", "offset", "data.*")
    )

    first_row = (
        events_df
        .orderBy("partition", "offset")
        .first()
    )

    if first_row is None:
        raise ValueError("No event matches found in Kafka")

    return first_row

def publish_market_matches(matched_markets_df):
    kafka_df = matched_markets_df.select(
        F.concat_ws(
            "|",
            F.col("kalshi_contract_id"),
            F.col("polymarket_contract_id")
        ).alias("key"),

        F.to_json(
            F.struct(*matched_markets_df.columns)
        ).alias("value")
    )

    (
        kafka_df.write
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("topic", "matched-markets")
        .save()
    )



# Settings
REPO_ROOT = Path(__file__).resolve().parents[2]
EVENT_KEY = "us-president-2028-general"
KALSHI_API = "https://external-api.kalshi.com/trade-api/v2"
POLYMARKET_API = "https://gamma-api.polymarket.com"
EMBEDDING_MODEL = "sentence-transformers/all-MiniLM-L6-v2"
TOP_MATCHES = 10
MATCHES_PER_CONTRACT = 1
SAVE_PARQUET = False


# Retry transient API errors and respect numeric Retry-After headers.
def get_json(url, **params):
    if params:
        url = f"{url}?{urlencode(params)}"
    for attempt in range(3):
        request = Request(url, headers={
            "Accept": "application/json",
            "User-Agent": "big-data-final-project/1.0",
        })
        try:
            with urlopen(request, timeout=15) as response:
                return json.load(response)
        except (HTTPError, URLError, TimeoutError) as error:
            retryable = not isinstance(error, HTTPError) or error.code in {429, 500, 502, 503, 504}
            if not retryable or attempt == 2:
                raise
            retry_after = error.headers.get("Retry-After", "") if isinstance(error, HTTPError) else ""
            delay = max(2 ** attempt, int(retry_after)) if retry_after.isdigit() else 2 ** attempt
            time.sleep(delay)


# Shared contract schema and exchange-specific normalization
CONTRACT_FIELDS = [
    "exchange", "event_key", "event_id", "contract_id", "no_token_id", "outcome",
    "event_title", "title", "yes_label", "outcome_label", "rules", "close_time", "source_url",
]
CONTRACT_SCHEMA = ", ".join(f"{field} STRING" for field in CONTRACT_FIELDS) + ", fetched_at TIMESTAMP"


def json_list(value):
    return json.loads(value) if isinstance(value, str) else (value or [])


def contract_records(
    kalshi_event, polymarket_event, *, kalshi_event_id, polymarket_event_id
):
    kalshi, polymarket = {}, {}

    for market in kalshi_event.get("markets", []):
        if market.get("status") != "active" or market.get("market_type") != "binary":
            continue

        ticker = market["ticker"]
        # The Kalshi event response includes nested markets. Each market's
        # yes_sub_title supplies the raw yes_label, such as "Toluca".
        label = market.get("yes_sub_title")

        kalshi[ticker] = {
            "exchange": "kalshi",
            "event_id": kalshi_event_id,
            "contract_id": ticker,
            "no_token_id": None,
            "outcome": "YES",
            "event_title": kalshi_event["title"],
            "title": market["title"],
            "yes_label": label,
            "outcome_label": label,
            "rules": " ".join(filter(None, [
                market.get("rules_primary"),
                market.get("rules_secondary")
            ])),
            "close_time": market.get("close_time"),
            "source_url": f"{KALSHI_API}/markets/{ticker}",
        }

    for market in polymarket_event.get("markets", []):
        if market.get("closed") or not market.get("acceptingOrders"):
            continue

        outcomes = [
            str(value).casefold()
            for value in json_list(market.get("outcomes"))
        ]

        tokens = json_list(market.get("clobTokenIds"))

        if len(tokens) != 2 or len(outcomes) != 2 or set(outcomes) != {"yes", "no"}:
            continue

        # Token IDs follow the API outcome order, which may put NO first.
        yes_token = str(tokens[outcomes.index("yes")])
        no_token = str(tokens[outcomes.index("no")])

        # The Polymarket event-by-slug response supplies groupItemTitle as the
        # named option (for example, "Toluca"). Store it as the raw yes_label.
        # The outcomes array identifies which token belongs to YES.
        label = market.get("groupItemTitle")

        polymarket[yes_token] = {
            "exchange": "polymarket",
            "event_id": polymarket_event_id,
            "contract_id": yes_token,
            "no_token_id": no_token,
            "outcome": "YES",
            "event_title": polymarket_event["title"],
            "title": market["question"],
            "yes_label": label,
            "outcome_label": label,
            "rules": market.get("description"),
            "close_time": market.get("endDate"),
            "source_url": f"https://polymarket.com/event/{polymarket_event_id}/{market['slug']}",
        }

    return list(kalshi.values()), list(polymarket.values())


# Embedding features and Spark pair scoring
def contract_text(row):
    return "\n".join([
        f"Event: {row['event_title'] or ''}",
        f"Question: {row['title'] or ''}",
        f"YES outcome: {row['outcome_label'] or ''}",
    ])


def embed_contracts(frame, model, model_name):
    rows = frame.orderBy("contract_id").collect()
    schema = StructType(list(frame.schema.fields) + [
        StructField("embedding", ArrayType(DoubleType()), nullable=False),
        StructField("embedding_model", StringType(), nullable=False),
    ])
    if not rows:
        return frame.sparkSession.createDataFrame([], schema)
    vectors = model.encode(
        [contract_text(row) for row in rows], normalize_embeddings=True,
        convert_to_numpy=True, show_progress_bar=True,
    )
    if len(vectors) != len(rows):
        raise ValueError("Expected one embedding per contract")
    return frame.sparkSession.createDataFrame([
        (*row, [float(value) for value in vector], model_name)
        for row, vector in zip(rows, vectors)
    ], schema)


def score_contract_pairs(kalshi_embeddings, polymarket_embeddings):
    def features(frame, prefix):
        return frame.select(*[
            F.col(field).alias(f"{prefix}_{field}")
            for field in CONTRACT_FIELDS + ["embedding"]
        ])

    pairs = features(kalshi_embeddings, "kalshi").crossJoin(
        features(polymarket_embeddings, "polymarket")
    )

    # Normalized labels are evidence for review. Ranking uses cosine similarity.
    def normalize(column):
        return F.regexp_replace(
            F.lower(F.coalesce(F.col(column), F.lit(""))),
            r"[^\p{L}\p{N}]",
            "",
        )

    kalshi_label = normalize("kalshi_outcome_label")
    polymarket_label = normalize("polymarket_outcome_label")
    return (
        pairs.withColumn("cosine_similarity", F.expr(
            "aggregate(zip_with(kalshi_embedding, polymarket_embedding, (a, b) -> a * b), "
            "cast(0 as double), (total, value) -> total + value)"
        ))
        .drop("kalshi_embedding", "polymarket_embedding")
        .withColumn("same_outcome_label", (kalshi_label != "") & (kalshi_label == polymarket_label))
        .withColumn("match_id", F.sha2(F.to_json(F.struct("kalshi_contract_id", "polymarket_contract_id")), 256))
        .withColumn("embedding_model", F.lit(EMBEDDING_MODEL))
        .withColumn("status", F.lit("needs_review"))
    )


def main():
    from sentence_transformers import SentenceTransformer

    # 1. Load the event pair and outcome aliases from the existing section catalog.
    # sections = json.loads((REPO_ROOT / "contract_matching/discovery/sections.json").read_text())
    # selected_event = sections[EVENT_KEY]
    # kalshi_event_id = selected_event["kalshi_event_ticker"]
    # polymarket_event_id = selected_event["polymarket_event_slug"]
    # outcome_aliases = selected_event.get("outcome_aliases", {})

    # print(f"Event: {selected_event['title']}")
    # print(f"Kalshi: {kalshi_event_id}")
    # print(f"Polymarket: {polymarket_event_id}")

    # Use this interpreter for Spark workers and UTC for session timestamps.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    print(f"Spark Python: {sys.executable}")

    spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("Contract matching")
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
        event = read_event_match(spark)

        kalshi_event_id = event["kalshi_event_id"]
        polymarket_event_id = event["polymarket_event_id"]

        print("Kalshi:", kalshi_event_id)
        print("Polymarket:", polymarket_event_id)
        # 2. Fetch both parent events and their nested markets.
        kalshi_event = get_json(
            f"{KALSHI_API}/events/{quote(kalshi_event_id, safe='')}",
            with_nested_markets="true",
        )["event"]
        polymarket_event = get_json(
            f"{POLYMARKET_API}/events/slug/{quote(polymarket_event_id, safe='')}"
        )
        fetched_at = datetime.now(timezone.utc)
        print(f"Kalshi returned {len(kalshi_event.get('markets', []))} markets")
        print(f"Polymarket returned {len(polymarket_event.get('markets', []))} markets")

        # 3. Keep all eligible binary contracts in separate Spark DataFrames.
        # Deduplicate by Kalshi ticker or Polymarket YES token and retain the NO token for quotes.
        kalshi_records, polymarket_records = contract_records(
            kalshi_event,
            polymarket_event,
            kalshi_event_id=kalshi_event_id,
            polymarket_event_id=polymarket_event_id,
        )
        kalshi_contracts_df = spark.createDataFrame(
            [tuple(row.get(field) for field in CONTRACT_FIELDS) + (fetched_at,) for row in kalshi_records],
            CONTRACT_SCHEMA,
        )
        polymarket_contracts_df = spark.createDataFrame(
            [tuple(row.get(field) for field in CONTRACT_FIELDS) + (fetched_at,) for row in polymarket_records],
            CONTRACT_SCHEMA,
        )
        for name, frame in (("Kalshi", kalshi_contracts_df), ("Polymarket", polymarket_contracts_df)):
            print(f"{name}: {frame.count()} active binary contracts")
            frame.select("contract_id", "yes_label", "title").show(10, truncate=False)

        # 4. Embed the event title, contract question, and alias-adjusted YES label on the driver.
        embedding_model = SentenceTransformer(EMBEDDING_MODEL)
        kalshi_embeddings_df = embed_contracts(kalshi_contracts_df, embedding_model, EMBEDDING_MODEL)
        polymarket_embeddings_df = embed_contracts(polymarket_contracts_df, embedding_model, EMBEDDING_MODEL)

        # 5. Score every cross-exchange pairing within the selected event.
        # The dot product of normalized embeddings gives cosine similarity.
        contract_pair_scores_df = score_contract_pairs(kalshi_embeddings_df, polymarket_embeddings_df)
        expected_pairs = len(kalshi_records) * len(polymarket_records)
        actual_pairs = contract_pair_scores_df.count()
        assert actual_pairs == expected_pairs
        print(f"Scored {actual_pairs:,} pairs within {EVENT_KEY}")

        # 6. Rank globally and per Kalshi contract, using contract IDs to break ties.
        # Multiple Kalshi contracts can share the same best Polymarket counterpart.
        assert TOP_MATCHES > 0 and MATCHES_PER_CONTRACT > 0
        order = [F.desc("cosine_similarity"), "kalshi_contract_id", "polymarket_contract_id"]
        top_matches_df = contract_pair_scores_df.orderBy(*order).limit(TOP_MATCHES)
        window = Window.partitionBy("kalshi_contract_id").orderBy(
            F.desc("cosine_similarity"), "polymarket_contract_id"
        )
        best_matches_df = (
            contract_pair_scores_df.withColumn("rank", F.row_number().over(window))
            .filter(F.col("rank") <= MATCHES_PER_CONTRACT)
        )

        print("Highest-scoring pairs overall:")
        top_matches_df.select(
            "kalshi_yes_label", "polymarket_yes_label",
            F.round("cosine_similarity", 4).alias("cosine_similarity"),
            "same_outcome_label", "status",
        ).show(TOP_MATCHES, truncate=False)

        print("Best counterpart per Kalshi contract with cosine similarity above 0.8:")

        filtered_matches_df = best_matches_df.filter(
            (F.col("cosine_similarity") > 0.8) &
            (
                F.regexp_replace(F.lower(F.col("kalshi_yes_label")), "[^a-z0-9]", "") ==
                F.regexp_replace(F.lower(F.col("polymarket_yes_label")), "[^a-z0-9]", "")
            )
        )

        print("Filtered market matches:")
        filtered_matches_df.select(
            "kalshi_title", "kalshi_yes_label",
            "polymarket_title", "polymarket_yes_label",
            "cosine_similarity", "kalshi_contract_id", "polymarket_contract_id"
        ).orderBy("cosine_similarity", ascending=False).show(100, truncate=False)

        # 7. Show settlement rules and close times for the strongest candidate.
        # Similarity measures wording. Settlement equivalence requires review.
        # top_matches_df.select(
        #     "kalshi_yes_label", "polymarket_yes_label", "kalshi_rules", "polymarket_rules",
        #     "kalshi_close_time", "polymarket_close_time", "kalshi_source_url", "polymarket_source_url",
        # ).show(1, truncate=False)

        # Publish matched markets to Kafka
        publish_market_matches(filtered_matches_df)

        print("Matched markets published to Kafka")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
