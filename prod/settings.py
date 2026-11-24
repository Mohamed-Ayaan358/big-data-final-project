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

DATA_DIR = Path(__file__).resolve().parent / "data"
BROKER = "127.0.0.1:9092"
KAFKA_PARTITIONS = 3

# Matching settings
SECTION = "Sports"
EVENT_LIMIT = 2000
TOP_EVENTS = 10
SIMILARITY_THRESHOLD = 0.9
ALIASES_FILE = None
REQUIRE_SAME_LABEL = False

# Live price settings: requests are paced across a small worker pool.
WATCH_QUOTES = True
REFRESH_SECONDS = 15
QUOTE_WORKERS = 4
REQUEST_INTERVAL = 0.15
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
    stages = {
        "events": dict(
            section=SECTION,
            event_limit=EVENT_LIMIT,
            top_events=TOP_EVENTS,
            output_topic="matched-events",
        ),
        "markets": dict(
            input_topic="matched-events",
            output_topic="matched-markets",
            group="prod-market-matcher",
            aliases=ALIASES_FILE,
            require_same_label=REQUIRE_SAME_LABEL,
        ),
        "quotes": dict(
            input_topic="matched-markets",
            output_topic="quote-updates",
            group="prod-quote-fetcher",
            cost_buffer=COST_BUFFER,
            watch=WATCH_QUOTES,
        ),
        "archive": dict(
            topic="quote-updates",
            group="prod-parquet-history",
            output=DATA_DIR / "history",
            watch=True,
        ),
    }
    return SimpleNamespace(**common, **stages[stage])
