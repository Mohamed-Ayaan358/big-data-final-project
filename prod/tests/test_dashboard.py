"""Integration checks using temporary Parquet fixtures and a local HTTP server."""

import contextlib
import http.client
import io
import json
import sys
import tempfile
import threading
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "dashboard"))

import server as dashboard
from helpers.dashboard_data import ArchiveReader
from helpers.kafka import archive_batch


def comparison(stamp=1000, **changes):
    data = {
        "match_id": "fixture-pair",
        "buy_yes_exchange": "kalshi",
        "kalshi_yes_label": "Fixture outcome",
        "polymarket_yes_label": "Fixture outcome",
        "section": "sports",
        "max_fetch_age_seconds": 2,
        "recent_snapshot": True,
        "is_candidate": True,
        "spread_after_buffer": 0.01,
    }
    data.update(changes)
    return {
        "record_type": "comparison",
        "recorded_at": datetime.fromtimestamp(stamp, timezone.utc).isoformat(),
        "data": data,
    }


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.reader = ArchiveReader(self.root)

    def save(self, *records):
        with contextlib.redirect_stdout(io.StringIO()):
            archive_batch(records, self.root / "history")

    def test_archive_updates_reach_dashboard_without_spark_snapshots(self):
        self.save(comparison())
        result = dashboard.snapshot("comparisons", self.root, 100, now=1001)
        self.assertEqual(result["source"], "kafka-parquet")
        self.assertTrue(result["rows"][0]["live_candidate"])
        self.save(comparison(1010, is_candidate=False, spread_after_buffer=-0.01))
        result = dashboard.snapshot("comparisons", self.root, 100, now=1011)
        self.assertEqual(result["total"], 1)
        self.assertFalse(result["rows"][0]["live_candidate"])
        self.assertEqual(result["rows"][0]["spread_after_buffer"], -0.01)

    def test_newest_timestamp_wins_and_both_directions_survive(self):
        self.save(
            comparison(1010),
            comparison(1000, spread_after_buffer=0.5),
            comparison(1010, buy_yes_exchange="polymarket"),
        )
        result = self.reader.snapshot("comparison", 100, 1011)
        self.assertEqual(result["total"], 2)
        self.assertEqual(
            [row["spread_after_buffer"] for row in result["rows"]], [0.01, 0.01]
        )

    def test_age_uses_record_timestamp_not_new_file_modification_time(self):
        self.save(comparison())
        result = self.reader.snapshot("comparison", 100, 1119)
        self.assertFalse(result["rows"][0]["fresh"])
        self.assertEqual(result["candidates"], 0)

    def test_quiet_stream_uses_health_age_instead_of_price_age(self):
        self.save(comparison(1000, max_fetch_age_seconds=3600,
            uses_websocket_health=True, max_health_age_seconds=1))
        current = self.reader.snapshot("comparison", 100, 1010)
        self.assertTrue(current["rows"][0]["fresh"])
        self.assertTrue(current["rows"][0]["live_candidate"])
        failed = self.reader.snapshot("comparison", 100, 1050)
        self.assertFalse(failed["rows"][0]["fresh"])

    def test_unchanged_archive_is_not_read_again(self):
        self.save(comparison())
        from helpers import dashboard_data

        with patch.object(
            dashboard_data.pq, "read_table", wraps=dashboard_data.pq.read_table
        ) as read:
            self.reader.snapshot("comparison", 100, 1001)
            self.reader.snapshot("comparison", 100, 1002)
            self.assertEqual(read.call_count, 1)

    def test_quote_records_are_loaded_from_the_same_archive(self):
        self.save(
            {
                "record_type": "quote",
                "recorded_at": "2026-11-24T12:00:00+00:00",
                "data": {
                    "exchange": "kalshi",
                    "contract_id": "fixture-contract",
                    "ask": 0.5,
                },
            }
        )
        result = dashboard.snapshot("quotes", self.root, 100)
        self.assertEqual(result["rows"][0]["contract_id"], "fixture-contract")

    def test_unsafe_trade_links_do_not_reach_frontend(self):
        self.save(comparison(kalshi_trade_url="https://example.com/unsafe"))
        result = dashboard.snapshot("comparisons", self.root, 100, now=1001)
        self.assertIsNone(result["rows"][0]["kalshi_trade_url"])


class PipelineControlTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.job = Mock()
        self.job.status.return_value = {
            "enabled": True,
            "state": "running",
            "running": True,
            "section": "sports",
            "log": "Fixture run log",
        }
        self.server = dashboard.make_server("127.0.0.1", 0, self.root, job=self.job)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.host = f"127.0.0.1:{self.server.server_port}"

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()
        self.temp.cleanup()

    def request(self, path, body=None, **headers):
        connection = http.client.HTTPConnection(self.host, timeout=5)
        method = "GET" if body is None else "POST"
        payload = json.dumps(body) if body is not None else None
        connection.request(
            method, path, payload, {"Content-Type": "application/json", **headers}
        )
        response = connection.getresponse()
        data = json.loads(response.read())
        connection.close()
        return response.status, data

    def test_start_stop_and_status_use_the_existing_pipeline_job(self):
        self.assertEqual(
            self.request("/api/pipeline/start", {"section": "politics"})[0], 200
        )
        self.job.start.assert_called_once_with("politics")
        status, data = self.request("/api/pipeline")
        self.assertEqual(status, 200)
        self.assertEqual(data["log"], "Fixture run log")
        self.assertEqual(self.request("/api/pipeline/stop", {})[0], 200)
        self.job.stop.assert_called_once()

    def test_bad_section_and_cross_site_calls_cannot_start_workers(self):
        self.assertEqual(
            self.request("/api/pipeline/start", {"section": "bad"})[0], 400
        )
        self.assertEqual(
            self.request("/api/pipeline/start", {}, Origin="https://example.com")[0],
            403,
        )
        self.assertEqual(
            self.request("/api/pipeline/start", {}, Host="example.com")[0], 400
        )
        self.job.start.assert_not_called()

    def test_custom_data_directory_keeps_controls_disabled(self):
        self.server.job = None
        status, data = self.request("/api/pipeline")
        self.assertEqual(status, 200)
        self.assertFalse(data["enabled"])
        self.assertEqual(self.request("/api/pipeline/start", {})[0], 409)
        self.job.start.assert_not_called()


if __name__ == "__main__":
    unittest.main()
