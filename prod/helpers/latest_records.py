"""Update the current Parquet records by ID instead of appending full snapshots."""

import json
import os
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from helpers.kafka import json_default


def record_key(kind, data):
    if kind == "quote":
        return str(data["exchange"]), str(data["contract_id"])
    if kind == "comparison":
        return str(data["match_id"]), str(data["buy_yes_exchange"])
    raise ValueError("Unknown quote update type")


class LatestRecords:
    """One current row per contract or comparison direction; files hold <=1,000 rows."""

    def __init__(self, data_dir):
        self.data_dir = Path(data_dir)
        self.output = self.data_dir / "latest"
        self.records = {"quote": {}, "comparison": {}}
        for path in self.output.glob("*.parquet"):
            for row in pq.read_table(path).to_pylist():
                kind, data = row["record_type"], json.loads(row["data_json"])
                key = record_key(kind, data)
                old = self.records[kind].get(key)
                if old is None or datetime.fromisoformat(
                    row["recorded_at"]
                ) >= datetime.fromisoformat(old["recorded_at"]):
                    self.records[kind][key] = row

    def active_keys(self):
        """Old Kafka records cannot restore pairs removed from the current registry."""
        path = self.data_dir / "tracked_pairs.json"
        if not path.exists():
            return None
        pairs = json.loads(path.read_text())
        quotes = set()
        for pair in pairs.values():
            quotes.add(("kalshi", str(pair["kalshi_contract_id"])))
            quotes.add(("polymarket", str(pair["polymarket_contract_id"])))
            if pair.get("polymarket_no_token_id"):
                quotes.add(("polymarket", str(pair["polymarket_no_token_id"])))
        comparisons = {
            (str(key), direction)
            for key in pairs
            for direction in ("kalshi", "polymarket")
        }
        return {"quote": quotes, "comparison": comparisons}

    def update(self, records):
        # Validate the entire batch before changing state or acknowledging Kafka.
        prepared = []
        for record in records:
            kind, data = record["record_type"], record["data"]
            key = record_key(kind, data)
            stamp = datetime.fromisoformat(record["recorded_at"])
            if stamp.tzinfo is None:
                raise ValueError("Update timestamps must include a timezone")
            prepared.append(
                (
                    kind,
                    key,
                    {
                        "record_type": kind,
                        "recorded_at": stamp.isoformat(),
                        "data_json": json.dumps(data, default=json_default),
                    },
                )
            )
        active = self.active_keys()
        changed = set()
        if active is not None:
            for kind, saved in self.records.items():
                removed = set(saved) - active[kind]
                for key in removed:
                    del saved[key]
                if removed:
                    changed.add(kind)
        for kind, key, row in prepared:
            if active is not None and key not in active[kind]:
                continue
            old = self.records[kind].get(key)
            if old and datetime.fromisoformat(
                old["recorded_at"]
            ) > datetime.fromisoformat(row["recorded_at"]):
                continue
            if old != row:
                self.records[kind][key] = row
                changed.add(kind)
        if not changed:
            return
        self.output.mkdir(parents=True, exist_ok=True)
        for kind in sorted(changed):
            self.write_kind(kind)
        (self.output / "_SUCCESS").touch()
        print(
            f"Updated latest Parquet: {sum(len(rows) for rows in self.records.values())} current records",
            flush=True,
        )

    def write_kind(self, kind):
        rows = [row for _, row in sorted(self.records[kind].items())]
        written = set()
        for start in range(0, len(rows), 1000):
            destination = self.output / f"{kind}-{start // 1000:05d}.parquet"
            temporary = destination.with_suffix(".tmp")
            try:
                pq.write_table(
                    pa.Table.from_pylist(rows[start : start + 1000]), temporary
                )
                with temporary.open("rb") as source:
                    os.fsync(source.fileno())
                temporary.replace(destination)
            finally:
                temporary.unlink(missing_ok=True)
            written.add(destination)
        # Remove only this writer's superseded current-data shards, never old backups.
        for path in self.output.glob(f"{kind}-*.parquet"):
            if path not in written:
                path.unlink()
