"""Current-state storage checks; unit fixtures never enter the live Kafka topics."""

import json
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pyarrow.parquet as pq
from filelock import FileLock, Timeout

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from helpers import kafka
from helpers.dashboard_data import ArchiveReader
from helpers.latest_records import LatestRecords
from market_tracker import legacy_topic_allowed


def quote(stamp, contract="unit-contract", **values):
    return {
        "record_type": "quote",
        "recorded_at": datetime.fromtimestamp(stamp, timezone.utc).isoformat(),
        "data": {"exchange": "kalshi", "contract_id": contract, "ask": 0.4, **values},
    }


def comparison(stamp, match_id):
    return {
        "record_type": "comparison",
        "recorded_at": datetime.fromtimestamp(stamp, timezone.utc).isoformat(),
        "data": {
            "match_id": match_id,
            "buy_yes_exchange": "kalshi",
            "kalshi_yes_label": "Unit outcome",
            "polymarket_yes_label": "Unit outcome",
        },
    }


class LatestRecordsTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.store = LatestRecords(self.root)

    def test_repeated_updates_replace_one_row_in_one_file(self):
        for index in range(20):
            self.store.update([quote(1000 + index, stream_checked_at=index)])
        paths = list((self.root / "latest").glob("*.parquet"))
        self.assertEqual(len(paths), 1)
        rows = pq.read_table(paths[0]).to_pylist()
        self.assertEqual(len(rows), 1)
        self.assertEqual(json.loads(rows[0]["data_json"])["stream_checked_at"], 19)
        self.assertEqual(len(LatestRecords(self.root).records["quote"]), 1)
        self.assertFalse((self.root / "history").exists())

    def test_old_or_identical_replays_do_not_overwrite_current_quote(self):
        current = quote(1010, ask=0.5)
        self.store.update([current])
        path = next((self.root / "latest").glob("*.parquet"))
        modified = path.stat().st_mtime_ns
        self.store.update([quote(1000, ask=0.1), current])
        self.assertEqual(path.stat().st_mtime_ns, modified)
        self.assertEqual(
            json.loads(pq.read_table(path).to_pylist()[0]["data_json"])["ask"], 0.5
        )

    def test_shards_are_bounded_and_removed_contracts_do_not_return(self):
        self.store.update([quote(1000, contract=f"unit-{i}") for i in range(1001)])
        paths = list((self.root / "latest").glob("*.parquet"))
        self.assertEqual(sorted(pq.read_metadata(p).num_rows for p in paths), [1, 1000])
        pairs = {
            "unit-pair": {
                "kalshi_contract_id": "unit-0",
                "polymarket_contract_id": "unit-yes",
            }
        }
        (self.root / "tracked_pairs.json").write_text(json.dumps(pairs))
        self.store.update([])
        self.store.update([quote(2000, contract="unit-99")])
        paths = list((self.root / "latest").glob("*.parquet"))
        self.assertEqual(len(paths), 1)
        self.assertEqual(pq.read_metadata(paths[0]).num_rows, 1)
        self.assertEqual(set(self.store.records["quote"]), {("kalshi", "unit-0")})

    def test_current_view_cannot_fall_back_to_old_history(self):
        kafka.archive_batch([comparison(5000, "old-pair")], self.root / "history")
        reader = ArchiveReader(self.root)
        self.assertEqual(
            reader.snapshot("comparison", 10, 5000)["rows"][0]["match_id"], "old-pair"
        )
        self.store.update([comparison(1000, "current-pair")])
        current = reader.snapshot("comparison", 10, 1001)
        self.assertEqual(current["source"], "kafka-latest")
        self.assertEqual([r["match_id"] for r in current["rows"]], ["current-pair"])
        (self.root / "tracked_pairs.json").write_text("{}")
        self.store.update([])
        empty = reader.snapshot("comparison", 10, 1002)
        self.assertEqual(empty["rows"], [])
        self.assertEqual(empty["source"], "kafka-latest")

    def test_bad_batch_does_not_partly_update_state(self):
        with self.assertRaises(KeyError):
            self.store.update([quote(1000), {}])
        self.assertEqual(self.store.records["quote"], {})
        self.assertFalse((self.root / "latest").exists())

    def test_second_saver_is_blocked_before_it_can_consume_kafka(self):
        output = self.root / "latest"
        output.mkdir()
        config = SimpleNamespace(
            data_dir=self.root, output=output, idle_seconds=5, max_records=1000
        )
        with (
            FileLock(str(output / ".writer.lock")),
            patch.object(kafka, "stage_settings", return_value=config),
            patch.object(kafka, "create_consumer", Mock()) as consume,
        ):
            with self.assertRaises(Timeout):
                kafka.main()
            consume.assert_not_called()

    def test_legacy_tracker_cannot_publish_to_pipeline_topics(self):
        from settings import stage_settings

        for stage in ("events", "markets", "quotes", "tracker"):
            self.assertFalse(legacy_topic_allowed(stage_settings(stage).output_topic))
        self.assertTrue(legacy_topic_allowed("unit-separate-legacy-preview"))


if __name__ == "__main__":
    unittest.main()
