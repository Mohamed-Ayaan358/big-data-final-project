"""Project settings. Run the scripts directly; no command-line arguments needed."""

import os
import sys
from pathlib import Path
from types import SimpleNamespace

# Python.org installations on macOS may not have their certificate bundle set up.
# Use the system trust store when no custom certificate bundle is configured.
if sys.platform == "darwin" and Path("/etc/ssl/cert.pem").is_file():
    os.environ.setdefault("SSL_CERT_FILE", "/etc/ssl/cert.pem")
    os.environ.setdefault("REQUESTS_CA_BUNDLE", "/etc/ssl/cert.pem")

DATA_DIR = Path(os.environ.get("BD_DATA_DIR", Path(__file__).resolve().parent / "data"))
BROKER = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
KAFKA_PARTITIONS = 3
TOPIC_PREFIX = os.environ.get("BD_TOPIC_PREFIX", "")
GROUP_PREFIX = os.environ.get("BD_GROUP_PREFIX", "prod")

# Matching settings
SECTION = "Sports"
EVENT_LIMIT = 2000
TOP_EVENTS = 10
SIMILARITY_THRESHOLD = 0.9
ALIASES_FILE = None
REQUIRE_SAME_LABEL = False

# REST requests are used once at startup. WebSockets supply subsequent prices.
QUOTE_WORKERS = 4
REQUEST_INTERVAL = 0.15
WEBSOCKET_STATUS_SECONDS = 10  # Log health; this does not request exchange prices.
LOG_TIMEZONE = "America/New_York"
COST_BUFFER = 0.0
BATCH_SECONDS = 5
ARCHIVE_ROWS = 1000
SPARK_SHUFFLE_PARTITIONS = 8


def stage_settings(stage):
    """Give each existing stage only the settings it uses."""
    common = dict(
        broker=BROKER,
        data_dir=DATA_DIR,
        threshold=SIMILARITY_THRESHOLD,
        idle_seconds=BATCH_SECONDS,
        max_records=ARCHIVE_ROWS,
    )
    # A refresh has its own event queue and consumer group. Live workers keep
    # reading the existing matched-markets topic, with their offsets untouched.
    refresh = os.environ.get("BD_REFRESH_MARKETS") == "1"
    event_topic = TOPIC_PREFIX + (
        "matched-events-refresh" if refresh else "matched-events"
    )
    stages = {
        "events": dict(
            section=SECTION,
            event_limit=EVENT_LIMIT,
            top_events=TOP_EVENTS,
            output_topic=event_topic,
        ),
        "markets": dict(
            input_topic=event_topic,
            output_topic=TOPIC_PREFIX + "matched-markets",
            group=GROUP_PREFIX + ("-market-refresh" if refresh else "-market-matcher"),
            new_only=refresh,
            aliases=ALIASES_FILE,
            require_same_label=REQUIRE_SAME_LABEL,
        ),
        "quotes": dict(
            input_topic=TOPIC_PREFIX + "matched-markets",
            output_topic=TOPIC_PREFIX + "quote-updates",
            group=GROUP_PREFIX + "-quote-fetcher",
            cost_buffer=COST_BUFFER,
            show_tables=True,
        ),
        "tracker": dict(
            input_topic=TOPIC_PREFIX + "matched-markets",
            output_topic=TOPIC_PREFIX + "market-ticks",
            group=GROUP_PREFIX + "-websocket-tracker",
        ),
        "live": dict(
            input_topic=TOPIC_PREFIX + "market-ticks",
            output_topic=TOPIC_PREFIX + "quote-updates",
            group=GROUP_PREFIX + "-live-comparisons",
            cost_buffer=COST_BUFFER,
            show_tables=False,
        ),
        "archive": dict(
            topic=TOPIC_PREFIX + "quote-updates",
            group=GROUP_PREFIX + "-parquet-history",
            output=DATA_DIR / "latest",
            watch=True,
        ),
    }
    return SimpleNamespace(**common, **stages[stage])
