"""Discover parent events on Kalshi and Polymarket and rank candidate pairs."""


import json
import os
import re
import sys
import time
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from pyspark.sql import SparkSession, functions as F




# Settings
KALSHI_API = "https://external-api.kalshi.com/trade-api/v2"
POLYMARKET_API = "https://gamma-api.polymarket.com"
# Use None to scan all events, or pick a section from the mapping below.
SECTION = "Sports"
# Each entry maps to (Kalshi series category, Polymarket event tag slug).
SECTION_FILTERS = {
    "Sports": ("Sports", "sports"),
    "Politics": ("Politics", "politics"),
}
EVENT_LIMIT = 2000
EMBEDDING_MODEL = "sentence-transformers/all-MiniLM-L6-v2"
INCLUDE_CLOSED = False
TARGETED_SEARCH_LIMIT = 0

EVENT_SCHEMA = """
    exchange STRING, event_id STRING, title STRING, subtitle STRING,
    status STRING, category STRING, series_ticker STRING, tags ARRAY<STRING>,
    fetched_at TIMESTAMP
"""

def publish_to_kafka(matches_df):
    kafka_df = matches_df.select(
        F.concat_ws(
            "|",
            F.col("kalshi_event_id"),
            F.col("polymarket_event_id")
        ).alias("key"),

        F.to_json(
            F.struct(*matches_df.columns)
        ).alias("value")
    )

    kafka_df.write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("topic", "matched-events") \
        .save()



# HTTP requests and pagination
# Retry transient failures and deduplicate event IDs across pages.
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


def fetch_events(url, cursor_field, cursor_param, event_limit, id_field, *, series_tickers=None, **filters):
    if event_limit < 1:
        raise ValueError("event_limit must be positive")
    events = {}
    cursor = None
    seen_cursors = set()
    page_size = filters.get("limit", 50)
    while len(events) < event_limit:
        # Scan full pages when only some Kalshi events will pass the series filter.
        params = dict(filters)
        params["limit"] = page_size if series_tickers is not None else min(page_size, event_limit - len(events))
        if cursor:
            params[cursor_param] = cursor
        page = get_json(url, **params)
        for event in page["events"]:
            if series_tickers is not None and event.get("series_ticker") not in series_tickers:
                continue
            # Count each eligible event once, even if it appears on multiple pages.
            events.setdefault(str(event[id_field]), event)
            if len(events) == event_limit:
                return list(events.values())
        cursor = page.get(cursor_field)
        if not cursor:
            break
        if cursor in seen_cursors:
            raise RuntimeError(f"Repeated pagination cursor from {url}")
        seen_cursors.add(cursor)
    return list(events.values())


# Exchange collection and targeted search helpers
def collect_exchange(url, cursor_field, cursor_param, id_field, statuses, page_size, kalshi, **event_filters):
    collected = {}
    # Fill one quota per exchange, starting with open events.
    for status in statuses:
        remaining = EVENT_LIMIT - len(collected)
        if remaining <= 0:
            break
        filters = {"status": status} if kalshi else {"closed": str(status == "closed").lower()}
        events = fetch_events(
            url, cursor_field, cursor_param, remaining, id_field,
            limit=page_size, **filters, **event_filters,
        )
        for event in events:
            collected.setdefault(str(event[id_field]), (status, event))
    return list(collected.values())

def search_queries(event):
    title = event["title"].strip()
    stop_words = {"a", "an", "the", "of", "in", "on", "is", "will", "who", "what", "to"}
    words = re.findall(r"\w+", title.casefold())
    keywords = " ".join(word for word in words if word not in stop_words).split()[:8]
    return list(dict.fromkeys(query for query in (title, " ".join(keywords)) if query))


# Normalize exchange responses into a shared Spark schema
def event_row(exchange, status, event, fetched_at):
    return (
        exchange,
        str(event["event_ticker"] if exchange == "kalshi" else event["slug"]),
        event["title"],
        event.get("sub_title") or event.get("subtitle"),
        status,
        event.get("category"),
        event.get("series_ticker"),
        [tag["slug"] for tag in (event.get("tags") or []) if tag.get("slug")],
        fetched_at,
    )


# Build normalized embeddings on the driver and score pairs in Spark
def event_text(event):
    # Blank fields do not produce an artificial "Event:"-only embedding.
    return "\n".join(
        value.strip() for value in (event["title"], event["subtitle"])
        if value and value.strip()
    )


def embed_events(frame, model, model_name):
    rows = frame.select("event_id", "title", "subtitle", "status").orderBy("event_id").collect()
    texts = [event_text(row) for row in rows]
    nonempty_indices = [i for i, text in enumerate(texts) if text]
    dimension = model.get_sentence_embedding_dimension()
    if not dimension:
        raise ValueError("Model must expose a fixed embedding dimension")
    vectors = [[0.0] * dimension for _ in rows]
    if nonempty_indices:
        encoded = model.encode(
            [texts[i] for i in nonempty_indices],
            normalize_embeddings=True,
            convert_to_numpy=True,
            show_progress_bar=True,
        )
        if len(encoded) != len(nonempty_indices):
            raise ValueError("Model returned an unexpected number of embeddings")
        for index, vector in zip(nonempty_indices, encoded):
            if len(vector) != dimension:
                raise ValueError("Model returned an unexpected embedding dimension")
            vectors[index] = [float(value) for value in vector]
    return frame.sparkSession.createDataFrame(
        [(*row, vector, model_name) for row, vector in zip(rows, vectors)],
        "event_id STRING, title STRING, subtitle STRING, status STRING, "
        "embedding ARRAY<DOUBLE>, embedding_model STRING",
    )


def score_event_pairs(kalshi_embeddings, polymarket_embeddings):
    def features(frame, prefix):
        return frame.select(*[
            F.col(field).alias(f"{prefix}_{field}")
            for field in ("event_id", "title", "subtitle", "status", "embedding")
        ])

    event_pairs = features(kalshi_embeddings, "kalshi").crossJoin(
        features(polymarket_embeddings, "polymarket")
    )
    # The dot product of normalized embeddings gives cosine similarity.
    return (
        event_pairs.withColumn("cosine_similarity", F.expr(
            "aggregate(zip_with(kalshi_embedding, polymarket_embedding, (a, b) -> a * b), "
            "cast(0 as double), (total, value) -> total + value)"
        ))
        .drop("kalshi_embedding", "polymarket_embedding")
        .withColumn("embedding_model", F.lit(EMBEDDING_MODEL))
        .withColumn("review_status", F.lit("needs_review"))
    )


def main():
    from sentence_transformers import SentenceTransformer

    assert EVENT_LIMIT > 0 and TARGETED_SEARCH_LIMIT >= 0

    # Start local Spark with this script's Python interpreter and UTC timestamps.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    print(f"Spark Python: {sys.executable}")

    spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("Event discovery")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0")
    .config("spark.python.worker.faulthandler.enabled", "true")
    .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    try:
        # 1. Resolve the section filters and collect a balanced sample.
        kalshi_statuses = ("open", "closed", "settled") if INCLUDE_CLOSED else ("open",)
        polymarket_statuses = ("open", "closed") if INCLUDE_CLOSED else ("open",)

        kalshi_filters = {}
        polymarket_filters = {}
        if SECTION is not None:
            if SECTION not in SECTION_FILTERS:
                raise ValueError(f"Unknown section {SECTION!r}. Choose from {', '.join(SECTION_FILTERS)}.")
            kalshi_category, polymarket_tag = SECTION_FILTERS[SECTION]
            # Kalshi filters series by category. Resolve the eligible tickers once.
            series = get_json(f"{KALSHI_API}/series", category=kalshi_category)["series"]
            if not series:
                raise ValueError(f"Kalshi returned no series for category {kalshi_category!r}")
            kalshi_filters["series_tickers"] = {item["ticker"] for item in series}
            # Polymarket accepts the tag directly on its event listing endpoint.
            polymarket_filters["tag_slug"] = polymarket_tag

        print(f"Discovering section: {SECTION or 'All events'}")
        kalshi_events = collect_exchange(
            f"{KALSHI_API}/events", "cursor", "cursor", "event_ticker",
            kalshi_statuses, 200, kalshi=True, **kalshi_filters,
        )
        polymarket_events = collect_exchange(
            f"{POLYMARKET_API}/events/keyset", "next_cursor", "after_cursor", "slug",
            polymarket_statuses, 50, kalshi=False, **polymarket_filters,
        )
        print(f"Collected Kalshi: {len(kalshi_events)}; Polymarket: {len(polymarket_events)}")

        # Equalize sample sizes before the cross join so both exchanges contribute equally.
        balanced_count = min(len(kalshi_events), len(polymarket_events))
        if balanced_count < EVENT_LIMIT:
            print(f"Shortfall: retaining {balanced_count} events per exchange (target: {EVENT_LIMIT}).")
        kalshi_events = kalshi_events[:balanced_count]
        polymarket_events = polymarket_events[:balanced_count]
        print(f"Balanced sample: {balanced_count} events per exchange")

        # 2. Optionally search Polymarket using open Kalshi event titles.
        # Keep search results separate from the balanced sample used for scoring.
        searched_polymarket_events = {}
        open_kalshi_events = [event for status, event in kalshi_events if status == "open"]
        for event in open_kalshi_events[:TARGETED_SEARCH_LIMIT]:
            for query in search_queries(event):
                time.sleep(0.25)
                result = get_json(f"{POLYMARKET_API}/public-search", q=query, limit_per_type=10)
                for found in result.get("events") or []:
                    if found.get("slug") and found.get("closed") is False:
                        searched_polymarket_events[found["slug"]] = found
        print(f"Additional search returned {len(searched_polymarket_events)} distinct events")

        # 3. Create typed Spark DataFrames and inspect event titles.
        fetched_at = datetime.now(timezone.utc)
        kalshi_rows = [event_row("kalshi", status, event, fetched_at) for status, event in kalshi_events]
        polymarket_rows = [event_row("polymarket", status, event, fetched_at) for status, event in polymarket_events]

        kalshi_events_df = spark.createDataFrame(kalshi_rows, EVENT_SCHEMA)
        polymarket_events_df = spark.createDataFrame(polymarket_rows, EVENT_SCHEMA)
        search_rows = [
            event_row("polymarket", "open", event, fetched_at)
            for event in searched_polymarket_events.values()
        ]
        search_events_df = spark.createDataFrame(search_rows, EVENT_SCHEMA)

        for name, frame in (("Kalshi", kalshi_events_df), ("Polymarket", polymarket_events_df)):
            print(f"{name}: {frame.count()} events")
            frame.select("event_id", "title", "status").show(10, truncate=False)

        # Inspect a section-specific keyword before scoring the full sample.
        SEARCH_TERM = "nba" if SECTION == "Sports" else "president"
        for name, frame in (("Kalshi", kalshi_events_df), ("Polymarket", polymarket_events_df)):
            print(name)
            frame.filter(F.lower("title").contains(SEARCH_TERM.lower())).select(
                "event_id", "title", "status"
            ).show(30, truncate=False)

        # 4. Embed event titles and subtitles, then cross-join and score every pair.
        # The model runs on the driver and may download its files on first use.
        # A full sample of 2,000 per exchange yields 4 million pairs in Spark.
        embedding_model = SentenceTransformer(EMBEDDING_MODEL)
        kalshi_embeddings_df = embed_events(kalshi_events_df, embedding_model, EMBEDDING_MODEL)
        polymarket_embeddings_df = embed_events(polymarket_events_df, embedding_model, EMBEDDING_MODEL)

        event_pair_scores_df = score_event_pairs(kalshi_embeddings_df, polymarket_embeddings_df)
        expected_pairs = kalshi_events_df.count() * polymarket_events_df.count()
        actual_pairs = event_pair_scores_df.count()
        assert actual_pairs == expected_pairs
        print(f"Scored {actual_pairs:,} event pairs with {EMBEDDING_MODEL}")

        # 5. Show the ten highest-scoring candidates for review.
        # Rank at full precision and break ties by event ID. Round only for display.
        # Each result is a candidate for review, and an event may appear more than once.
        top_10_matches_df = (
            event_pair_scores_df
            .orderBy(F.desc("cosine_similarity"), "kalshi_event_id", "polymarket_event_id")
            .limit(10)
        )

        top_10_matches_df.select(
            "kalshi_event_id", "kalshi_title", "polymarket_event_id", "polymarket_title",
            F.round("cosine_similarity", 4).alias("cosine_similarity"), "review_status",
        ).show(10, truncate=False)

        # 6. Publish the top 10 matches to Kafka
        publish_to_kafka(top_10_matches_df)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
