"""Find source sections or matched contracts, independently of price tracking."""

import os
import subprocess
import sys

from filelock import FileLock, Timeout
from helpers.kafka import ensure_topics
from helpers.section_catalog import discover_sections, resolve_section
from pipeline import PROD, worker_environment
from settings import BROKER, DATA_DIR, KAFKA_PARTITIONS, stage_settings


def main():
    action = sys.argv[1] if len(sys.argv) > 1 else "sections"
    section = sys.argv[2] if len(sys.argv) > 2 else "all"
    if action not in ("sections", "markets") or len(sys.argv) > 3:
        raise ValueError(
            "Usage: python3 prod/discover.py [sections|markets] [SECTION|all]"
        )
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    # Protect direct terminal runs too; never allow two refreshes to share offsets.
    with FileLock(str(DATA_DIR / ".discovery.lock"), timeout=0):
        if action == "sections":
            from events import get_json

            discover_sections(DATA_DIR, get_json)
            return
        resolve_section(section, DATA_DIR)
        os.environ["BD_REFRESH_MARKETS"] = "1"
        ensure_topics(
            BROKER,
            [stage_settings(stage).output_topic for stage in ("events", "markets")],
            KAFKA_PARTITIONS,
        )
        environment = worker_environment(section)
        for filename, arguments in (("events.py", [section]), ("markets.py", [])):
            print(f"[DISCOVERY] Running {filename}", flush=True)
            subprocess.run(
                [sys.executable, str(PROD / filename), *arguments],
                env=environment,
                check=True,
            )
        print(
            "[DISCOVERY] Finished metadata refresh. Pairs are saved in matched_pairs.json. Running WebSockets follow new pairs; otherwise start live updates later. No REST price fetch.",
            flush=True,
        )


if __name__ == "__main__":
    try:
        main()
    except Timeout:
        raise SystemExit("Discovery is already running")
