"""Match active binary contracts within a saved Kalshi and Polymarket event pair."""

import json
import os
import sys
import time
import unicodedata
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

from helpers.kafka import json_dataframe, publish_frame, read_records, save_frame
from helpers.matching import compatible_outcomes
from helpers.live_quotes import load_pairs
from helpers.pair_store import save_matched_pairs
from helpers.sections import pair_section, section_index
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, DoubleType, StringType, StructField, StructType
from settings import SPARK_SHUFFLE_PARTITIONS, stage_settings

# Settings
KALSHI_API = "https://external-api.kalshi.com/trade-api/v2"
POLYMARKET_API = "https://gamma-api.polymarket.com"
EMBEDDING_MODEL = "sentence-transformers/all-MiniLM-L6-v2"


# Retry transient API errors and respect numeric Retry-After headers.
def get_json(url, **params):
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


# Shared contract schema and exchange-specific normalization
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
    return "\n".join(
        [
            f"Event: {row['event_title'] or ''}",
            f"Question: {row['title'] or ''}",
            f"YES outcome: {row['outcome_label'] or ''}",
        ]
    )


def embed_contracts(frame, model, model_name):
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


def canonical_label(label, aliases):
    text = unicodedata.normalize("NFKC", label or "").casefold().strip()
    text = aliases.get(text, text)
    return "".join(character for character in text if character.isalnum())


def match_event(spark, event, model, config, aliases):
    kalshi_id = event["kalshi_event_id"]
    polymarket_id = event["polymarket_event_id"]
    kalshi_event = get_json(
        f"{KALSHI_API}/events/{quote(kalshi_id, safe='')}", with_nested_markets="true"
    )["event"]
    polymarket_event = get_json(
        f"{POLYMARKET_API}/events/slug/{quote(polymarket_id, safe='')}"
    )
    records = contract_records(
        kalshi_event,
        polymarket_event,
        kalshi_event_id=kalshi_id,
        polymarket_event_id=polymarket_id,
    )
    frames = []
    fetched_at = datetime.now(timezone.utc)
    event_key = f"{kalshi_id}|{polymarket_id}"
    for exchange, rows in zip(("kalshi", "polymarket"), records):
        for row in rows:
            row["event_key"] = event_key
            label = (row["yes_label"] or "").casefold().strip()
            row["outcome_label"] = unicodedata.normalize(
                "NFKC", aliases.get(label, row["yes_label"] or "")
            )
        frame = spark.createDataFrame(
            [
                tuple(row.get(field) for field in CONTRACT_FIELDS) + (fetched_at,)
                for row in rows
            ],
            CONTRACT_SCHEMA,
        )
        save_frame(frame, config.data_dir, f"markets/{exchange}")
        frames.append(embed_contracts(frame, model, EMBEDDING_MODEL))
    scores = score_contract_pairs(*frames)
    window = Window.partitionBy("kalshi_contract_id").orderBy(
        F.desc("cosine_similarity"), "polymarket_contract_id"
    )
    selected = scores.withColumn("rank", F.row_number().over(window)).filter(
        (F.col("rank") == 1) & (F.col("cosine_similarity") > config.threshold)
    )
    # Label agreement is evidence by default, not a hard-coded regex gate.
    # The labels were alias-adjusted above; reuse Spark's Unicode-aware comparison.
    selected = selected.withColumn("label_agreement", F.col("same_outcome_label"))
    if config.require_same_label:
        selected = selected.filter(F.col("label_agreement"))
    rows = [row for row in selected.collect() if compatible_outcomes(row.asDict())]
    catalog_rows = [row.asDict(recursive=True) for row in rows]
    if config.new_only:
        tracked = load_pairs(config.data_dir)
        before = len(rows)
        rows = [row for row in rows if row["match_id"] not in tracked]
        print(
            f"[DISCOVERY] {len(rows)} new pairs; {before - len(rows)} already tracked"
        )
    selected = spark.createDataFrame(rows, selected.schema)
    section = pair_section(event, section_index(config.data_dir))
    selected = selected.withColumn("section", F.lit(section))
    selected = selected.cache()
    selected.select(
        "kalshi_yes_label",
        "polymarket_yes_label",
        "cosine_similarity",
        "label_agreement",
    ).show(100, truncate=False)
    save_frame(selected, config.data_dir, "markets/published")
    published = publish_frame(
        config.broker,
        config.output_topic,
        selected,
        ["kalshi_contract_id", "polymarket_contract_id"],
    )
    # Kafka and this durable catalog work even when all price workers are stopped.
    # Persist after Kafka acknowledges: a failed publish can safely be retried.
    save_matched_pairs(
        config.data_dir,
        [{**row, "section": section} for row in catalog_rows],
    )
    selected.unpersist()
    return published


def main():
    from sentence_transformers import SentenceTransformer

    config = stage_settings("markets")
    if (
        not -1 <= config.threshold <= 1
        or config.idle_seconds <= 0
        or config.max_records <= 0
    ):
        raise ValueError("Invalid threshold or limits")
    raw_aliases = json.loads(config.aliases.read_text()) if config.aliases else {}
    if not isinstance(raw_aliases, dict) or not all(
        isinstance(k, str) and isinstance(v, str) for k, v in raw_aliases.items()
    ):
        raise ValueError("Aliases must be a JSON object of strings")
    aliases = {
        unicodedata.normalize("NFKC", k).casefold().strip(): unicodedata.normalize(
            "NFKC", v
        )
        .casefold()
        .strip()
        for k, v in raw_aliases.items()
    }
    os.environ["PYSPARK_PYTHON"] = sys.executable
    spark = (
        SparkSession.builder.config(
            "spark.sql.shuffle.partitions", SPARK_SHUFFLE_PARTITIONS
        )
        .config("spark.python.use.daemon", "false")
        .master("local[2]")
        .appName("Market matching")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        with read_records(
            config.broker,
            config.input_topic,
            config.group,
            config.idle_seconds,
            config.max_records,
        ) as events:
            if not events:
                print("[DISCOVERY] No new event pairs; 0 contract pairs published")
                return
            frame = json_dataframe(spark, events)
            save_frame(frame, config.data_dir, "markets/event-input")
            model = SentenceTransformer(EMBEDDING_MODEL)
            unique_events = {
                (e["kalshi_event_id"], e["polymarket_event_id"]): e for e in events
            }
            published = 0
            for event in unique_events.values():
                published += match_event(spark, event, model, config, aliases)
            print(
                f"[DISCOVERY] Finished matching {len(unique_events)} event pairs; published {published} contract pairs",
                flush=True,
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
