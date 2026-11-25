"""Unit fixtures for book handling; these records are never published as live data."""

import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import quotes
from helpers.live_quotes import OrderBooks, empty_quote, merge_quote, tracker_record
from helpers.websocket_tracker import WebSocketTracker
from live_quotes import apply_updates

PAIR = dict(
    match_id="unit-pair",
    kalshi_contract_id="unit-kalshi",
    polymarket_contract_id="unit-yes",
    polymarket_no_token_id="unit-no",
    kalshi_yes_label="Unit outcome",
    polymarket_yes_label="Unit outcome",
    cosine_similarity=0.99,
    section="sports",
)


def poly_book(token="unit-yes", asks=None):
    return dict(
        event_type="book",
        asset_id=token,
        bids=[],
        asks=asks if asks is not None else [{"price": "0.4", "size": "7"}],
    )


class BookTests(unittest.TestCase):
    def setUp(self):
        self.books = OrderBooks()

    def test_yes_and_no_arrive_independently(self):
        cache = {}
        for row in self.books.polymarket_message(poly_book()):
            merge_quote(cache, row)
        first = tracker_record(PAIR, cache, "unit-test")
        self.assertEqual(first["polymarket"]["yes_buy"], 0.4)
        self.assertIsNone(first["polymarket"]["no_buy"])
        yes_time = first["polymarket"]["yes_ts"]
        for row in self.books.polymarket_message(poly_book("unit-no")):
            merge_quote(cache, row)
        second = tracker_record(PAIR, cache, "unit-test")
        self.assertEqual(second["polymarket"]["yes_ts"], yes_time)
        self.assertEqual(second["polymarket"]["no_buy"], 0.4)

    def test_empty_snapshot_clears_previous_ask(self):
        self.books.polymarket_message(poly_book())
        row = self.books.polymarket_message(poly_book(asks=[]))[0]
        self.assertIsNone(row["ask"])
        self.assertIsNone(row["ask_size"])

    def test_delta_replaces_size_and_removes_last_ask(self):
        self.books.polymarket_message(poly_book())
        change = dict(asset_id="unit-yes", side="SELL", price="0.4", size="2")
        message = dict(event_type="price_change", price_changes=[change])
        self.assertEqual(self.books.polymarket_message(message)[0]["ask_size"], 2)
        change["size"] = "0"
        self.assertIsNone(self.books.polymarket_message(message)[0]["ask"])

    def test_delta_before_snapshot_is_ignored(self):
        self.assertEqual(
            self.books.polymarket_message(
                dict(
                    event_type="price_change",
                    price_changes=[
                        dict(asset_id="unit-yes", side="SELL", price="0.4", size="2")
                    ],
                )
            ),
            [],
        )

    def test_kalshi_prices_use_actual_opposite_bids_and_sizes(self):
        message = dict(
            type="orderbook_snapshot",
            msg=dict(
                market_ticker="unit-kalshi",
                yes_dollars_fp=[["0.35", "5"]],
                no_dollars_fp=[["0.52", "9"]],
            ),
        )
        row = self.books.kalshi_message(message)[0]
        self.assertEqual((row["ask"], row["ask_size"]), (0.48, 9))
        self.assertEqual((row["no_ask"], row["no_ask_size"]), (0.65, 5))
        delta = dict(
            type="orderbook_delta",
            msg=dict(
                market_ticker="unit-kalshi",
                side="yes",
                price_dollars="0.35",
                delta_fp="-5",
            ),
        )
        self.assertIsNone(self.books.kalshi_message(delta)[0]["no_ask"])

    def test_older_replay_does_not_replace_newer_quote(self):
        cache = {}
        row = empty_quote("polymarket", "unit-yes")
        merge_quote(cache, row)
        older = {
            **row,
            "fetched_at": row["fetched_at"] - timedelta(seconds=10),
            "ask": 0.1,
        }
        self.assertFalse(merge_quote(cache, older))
        self.assertIsNone(cache[("polymarket", "unit-yes")]["ask"])

    def test_bad_levels_are_rejected(self):
        with self.assertRaises(ValueError):
            self.books.polymarket_message(poly_book(asks=[dict(price="1.1", size="5")]))


class ComparisonTests(unittest.TestCase):
    def test_unarrived_no_side_never_becomes_zero_or_candidate(self):
        now = datetime.now(timezone.utc)
        cache = {
            key: empty_quote(*key)
            for key in [("kalshi", "unit-kalshi"), ("polymarket", "unit-yes")]
        }
        cache[("kalshi", "unit-kalshi")].update(ask=0.2, ask_size=5)
        row = quotes.directional_record(PAIR, "kalshi", "polymarket", now, cache)
        self.assertIsNone(row["buy_no_ask"])
        self.assertIsNone(row["gross_spread"])
        self.assertFalse(row["is_candidate"])

    def test_new_yes_does_not_freshen_old_no(self):
        now = datetime.now(timezone.utc)
        cache = {}
        for key in [("kalshi", "unit-kalshi"), ("polymarket", "unit-no")]:
            cache[key] = empty_quote(*key)
            cache[key].update(ask=0.2, ask_size=5, fetched_at=now)
        cache[("polymarket", "unit-no")]["fetched_at"] = now - timedelta(seconds=180)
        row = quotes.directional_record(PAIR, "kalshi", "polymarket", now, cache)
        self.assertFalse(row["is_candidate"])
        self.assertFalse(row["recent_snapshot"])

    def test_quiet_books_stay_current_with_confirmed_socket_health(self):
        now = datetime.now(timezone.utc)
        cache = {}
        for key in [("kalshi", "unit-kalshi"), ("polymarket", "unit-no")]:
            cache[key] = {
                **empty_quote(*key),
                "ask": 0.2,
                "ask_size": 5,
                "fetched_at": now - timedelta(hours=1),
                "exchange_timestamp": now - timedelta(hours=1),
                "stream_connected": True,
                "stream_checked_at": now,
            }
        row = quotes.directional_record(PAIR, "kalshi", "polymarket", now, cache)
        self.assertTrue(row["is_candidate"])
        self.assertTrue(row["uses_websocket_health"])
        self.assertEqual(row["max_fetch_age_seconds"], 3600)
        cache[("kalshi", "unit-kalshi")]["stream_connected"] = False
        self.assertFalse(
            quotes.directional_record(PAIR, "kalshi", "polymarket", now, cache)[
                "is_candidate"
            ]
        )
        cache[("kalshi", "unit-kalshi")].update(
            stream_connected=True, stream_checked_at=now - timedelta(seconds=60)
        )
        self.assertFalse(
            quotes.directional_record(PAIR, "kalshi", "polymarket", now, cache)[
                "is_candidate"
            ]
        )

    def test_missing_size_does_not_crash_or_qualify(self):
        cache = {}
        for key in [("kalshi", "unit-kalshi"), ("polymarket", "unit-no")]:
            cache[key] = {**empty_quote(*key), "ask": 0.2}
        row = quotes.directional_record(
            PAIR, "kalshi", "polymarket", datetime.now(timezone.utc), cache
        )
        self.assertIsNone(row["top_size"])
        self.assertFalse(row["is_candidate"])

    def test_live_updates_do_not_call_rest(self):
        pairs, cache = {}, {}
        record = tracker_record(
            PAIR,
            {("polymarket", "unit-yes"): empty_quote("polymarket", "unit-yes")},
            "unit-test",
        )
        with patch.object(
            quotes, "fetch_quote", side_effect=AssertionError("REST in live path")
        ):
            self.assertTrue(apply_updates(pairs, cache, [record]))
        self.assertIn(PAIR["match_id"], pairs)

    def test_seed_exits_after_one_collection(self):
        from contextlib import contextmanager

        @contextmanager
        def batch(*args, **kwargs):
            yield [dict(PAIR)]

        with tempfile.TemporaryDirectory() as directory:
            config = SimpleNamespace(
                data_dir=Path(directory),
                broker="unused",
                input_topic="unused",
                group="unused",
                idle_seconds=1,
                max_records=10,
            )
            with (
                patch.object(quotes, "create_consumer", return_value=Mock()),
                patch.object(quotes, "read_records", side_effect=batch),
                patch.object(
                    quotes, "process_matches", return_value=([PAIR], {})
                ) as collect,
            ):
                quotes.seed_quotes(Mock(), config)
            collect.assert_called_once()
            self.assertTrue((Path(directory) / "quote_cache.json").exists())


class SubscriptionTests(unittest.TestCase):
    def test_all_pair_ids_and_both_tokens_are_subscribed(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            patch("helpers.websocket_tracker.Producer"),
        ):
            config = SimpleNamespace(
                data_dir=Path(directory),
                broker="unused",
                threshold=0.9,
                output_topic="unused",
            )
            tracker = WebSocketTracker(config, Mock())
            tracker.add_pair(PAIR)
            second = {
                **PAIR,
                "match_id": "unit-pair-2",
                "kalshi_contract_id": "unit-kalshi-2",
                "polymarket_no_token_id": "unit-no-2",
            }
            version = tracker.version
            tracker.add_pair(second)
            self.assertGreater(tracker.version, version)
            self.assertEqual(
                tracker.identifiers("polymarket"), {"unit-yes", "unit-no", "unit-no-2"}
            )
            self.assertEqual(
                tracker.identifiers("kalshi"), {"unit-kalshi", "unit-kalshi-2"}
            )
            tracker.apply([empty_quote("polymarket", "unit-yes")], "unit-test")
            self.assertEqual(
                tracker.producer.produce.call_count, 2
            )  # Shared token fans out.
            tracker.invalidate("polymarket")
            self.assertTrue(all(q["ask"] is None for q in tracker.cache.values()))

    def test_section_filter_does_not_subscribe_other_section(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict("os.environ", {"BD_SECTION": "politics"}),
            patch("helpers.websocket_tracker.Producer"),
        ):
            config = SimpleNamespace(
                data_dir=Path(directory), broker="unused", threshold=0.9
            )
            tracker = WebSocketTracker(config, Mock())
            self.assertFalse(tracker.add_pair(PAIR))
            self.assertEqual(tracker.identifiers("kalshi"), set())


class WebSocketStatusTests(unittest.TestCase):
    def test_quiet_connected_feed_does_not_invent_updates(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            patch("helpers.websocket_tracker.Producer"),
        ):
            config = SimpleNamespace(
                data_dir=Path(directory), broker="unused", threshold=0.9
            )
            tracker = WebSocketTracker(config, Mock())
            tracker.activity["kalshi"].update(
                state="connected",
                connections=1,
                messages=12,
                updates=8,
                previous_updates=3,
                last_update=95,
            )
            with patch("helpers.websocket_tracker.time.monotonic", return_value=100):
                active = tracker.status_lines(10)
                quiet = tracker.status_lines(10)
            self.assertIn("book updates: 8 (+5 in 10.0s)", active)
            self.assertIn("last book update: 5.0s ago", active)
            self.assertIn("Kalshi | connected", quiet)
            self.assertIn("book updates: 8 (+0 in 10.0s)", quiet)
            self.assertIn(
                "last book update: waiting", quiet
            )  # Polymarket has received none.

    def test_health_refresh_preserves_price_time_and_cannot_revive_missing_books(self):
        import time

        with (
            tempfile.TemporaryDirectory() as directory,
            patch("helpers.websocket_tracker.Producer"),
        ):
            config = SimpleNamespace(
                data_dir=Path(directory),
                broker="unused",
                threshold=0.9,
                output_topic="unused",
            )
            tracker = WebSocketTracker(config, Mock())
            tracker.add_pair(PAIR)
            record = tracker.books.polymarket_message(poly_book())[0]
            record["fetched_at"] -= timedelta(hours=1)
            tracker.apply([record], "polymarket")
            original = tracker.cache[("polymarket", "unit-yes")]["fetched_at"]
            tracker.activity["polymarket"].update(
                state="connected", last_health=time.monotonic()
            )
            tracker.refresh_health()
            self.assertEqual(
                tracker.cache[("polymarket", "unit-yes")]["fetched_at"], original
            )
            tracker.invalidate("polymarket")
            tracker.refresh_health()
            row = tracker.cache[("polymarket", "unit-yes")]
            self.assertIsNone(row["ask"])
            self.assertFalse(row["stream_connected"])

    def test_stopped_or_stale_worker_cannot_claim_healthy_status(self):
        from pipeline import PipelineJob

        with (
            tempfile.TemporaryDirectory() as directory,
            patch("pipeline.DATA_DIR", Path(directory)),
        ):
            path = Path(directory) / "websocket_status.txt"
            path.write_text("[WEB SOCKET CALL] Kalshi | connected")
            job = PipelineJob()
            self.assertNotIn("connected", job.websocket_status(False))
            with patch("pipeline.time.time", return_value=path.stat().st_mtime + 60):
                self.assertIn("Status is 60s old", job.websocket_status(True))


class PipelineOrderTests(unittest.TestCase):
    def test_rest_exits_before_tracker_and_is_not_restarted(self):
        import pipeline

        processes = []

        def launch(command, **kwargs):
            child = Mock()
            filename = Path(command[1]).name
            child.poll.return_value = (
                0 if filename in ("events.py", "markets.py", "quotes.py") else None
            )
            child.returncode = child.poll.return_value
            processes.append((filename, child))
            return child

        with (
            patch.object(pipeline.sys, "argv", ["pipeline.py", "all"]),
            patch.object(pipeline, "ensure_topics"),
            patch.object(pipeline, "load_pairs", return_value={"unit-pair": PAIR}),
            patch.object(pipeline.signal, "signal"),
            patch.object(
                pipeline.subprocess, "check_output", return_value="/unit/java"
            ),
            patch.object(pipeline.subprocess, "Popen", side_effect=launch),
            patch.object(pipeline.time, "sleep", side_effect=KeyboardInterrupt),
        ):
            with self.assertRaises(KeyboardInterrupt):
                pipeline.main()
        self.assertEqual(
            [name for name, _ in processes],
            [
                "kafka.py",
                "quotes.py",
                "market_tracker.py",
                "live_quotes.py",
            ],
        )
        for name, child in processes:
            if name in ("kafka.py", "market_tracker.py", "live_quotes.py"):
                child.terminate.assert_called_once()


class ResumeTests(unittest.TestCase):
    def test_reconnect_does_not_run_old_discovery_or_rest_collectors(self):
        import pipeline

        processes = []

        def launch(command, **kwargs):
            processes.append(Path(command[1]).name)
            child = Mock()
            child.poll.return_value = None
            return child

        with (
            patch.dict("os.environ", {"BD_RESUME_LIVE": "1"}),
            patch.object(pipeline.sys, "argv", ["pipeline.py", "all"]),
            patch.object(pipeline, "load_pairs", return_value={"unit-pair": PAIR}),
            patch.object(pipeline, "ensure_topics"),
            patch.object(pipeline.signal, "signal"),
            patch.object(
                pipeline.subprocess, "check_output", return_value="/unit/java"
            ),
            patch.object(pipeline.subprocess, "Popen", side_effect=launch),
            patch.object(pipeline.time, "sleep", side_effect=KeyboardInterrupt),
        ):
            with self.assertRaises(KeyboardInterrupt):
                pipeline.main()
        self.assertEqual(processes, ["kafka.py", "market_tracker.py", "live_quotes.py"])


if __name__ == "__main__":
    unittest.main()
