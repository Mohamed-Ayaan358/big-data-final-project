"""Read Kafka's Parquet backups for the web dashboard, without changing prices."""

import json
import math
import threading
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path

import pyarrow.parquet as pq

from helpers.matching import compatible_outcomes
from helpers.live_quotes import STREAM_HEALTH_SECONDS


class ArchiveReader:
    """Load new files once; keep the newest quote and comparison for each key."""

    def __init__(self, data_dir):
        self.data_dir = Path(data_dir)
        self.directory = self.data_dir / "history"
        self.current_mode = False
        self.signatures = {}
        self.latest = {"quote": {}, "comparison": {}}
        self.lock = threading.Lock()

    def refresh(self):
        current_mode = (self.data_dir / "latest" / "_SUCCESS").is_file()
        directory = self.data_dir / ("latest" if current_mode else "history")
        if directory != self.directory:
            self.signatures.clear()
            self.latest = {"quote": {}, "comparison": {}}
        self.directory, self.current_mode = directory, current_mode
        files = {
            path: (path.stat().st_mtime_ns, path.stat().st_size)
            for path in self.directory.glob("*.parquet")
            if not path.is_symlink() and path.is_file()
        }
        # Removing/replacing archives should also remove their cached records.
        if any(
            path not in files or files[path] != signature
            for path, signature in self.signatures.items()
        ):
            self.signatures.clear()
            self.latest = {"quote": {}, "comparison": {}}
        for path, signature in sorted(files.items()):
            if self.signatures.get(path) == signature:
                continue
            records = pq.read_table(
                path, columns=["record_type", "recorded_at", "data_json"]
            )
            for record in records.to_pylist():
                kind = record["record_type"]
                if kind not in self.latest:
                    continue
                stamp = datetime.fromisoformat(record["recorded_at"])
                if stamp.tzinfo is None:
                    raise ValueError("Archive timestamps must include a timezone")
                data = json.loads(record["data_json"])
                if kind == "comparison":
                    if not compatible_outcomes(data):
                        continue
                    key = (data["match_id"], data["buy_yes_exchange"])
                else:
                    key = (data["exchange"], data["contract_id"])
                saved = self.latest[kind].get(key)
                if saved is None or stamp.timestamp() >= saved[0]:
                    self.latest[kind][key] = (stamp.timestamp(), data)
            self.signatures[path] = signature

    def snapshot(self, kind, limit, now):
        with self.lock:
            self.refresh()
            entries = list(self.latest[kind].values())
        if not entries and self.current_mode:
            return {
                "available": True,
                "modified_at": None,
                "total": 0,
                "rows": [],
                "candidates": 0,
                "error": False,
                "source": "kafka-latest",
            }
        if not entries:
            # Older installs can still use their Spark snapshot directories.
            return None
        rows = []
        for stamp, saved in entries:
            row = dict(saved)
            row["received_at"] = datetime.fromtimestamp(stamp, timezone.utc).isoformat()
            if kind == "comparison":
                streamed = row.get("uses_websocket_health") is True
                fetch_age = (
                    row.get("max_health_age_seconds")
                    if streamed
                    else row.get("max_fetch_age_seconds")
                )
                expiry = STREAM_HEALTH_SECONDS if streamed else 120
                valid_age = (
                    isinstance(fetch_age, (int, float))
                    and not isinstance(fetch_age, bool)
                    and math.isfinite(fetch_age)
                    and fetch_age >= 0
                )
                age = now - stamp
                row["fresh"] = bool(
                    valid_age
                    and -5 <= age
                    and max(0, age) + fetch_age <= expiry
                    and row.get("recent_snapshot") is not False
                )
                row["live_candidate"] = row.get("is_candidate") is True and row["fresh"]
            rows.append(row)
        if kind == "comparison":
            rows.sort(
                key=lambda row: (
                    row.get("spread_after_buffer")
                    if isinstance(row.get("spread_after_buffer"), (int, float))
                    else float("-inf")
                ),
                reverse=True,
            )
        return {
            "available": True,
            "modified_at": datetime.fromtimestamp(
                max(stamp for stamp, _ in entries), timezone.utc
            ).isoformat(),
            "total": len(rows),
            "rows": rows[:limit],
            "candidates": sum(row.get("live_candidate", False) for row in rows),
            "error": False,
            "source": "kafka-latest" if self.current_mode else "kafka-parquet",
        }


@lru_cache(maxsize=8)
def archive_reader(data_dir):
    return ArchiveReader(data_dir)
