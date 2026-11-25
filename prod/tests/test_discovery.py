"""Metadata fixtures only: no invented contracts or prices go to live Kafka."""

import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import discover
import events
import pipeline
from helpers.live_quotes import save_json
from helpers.section_catalog import (
    discover_sections,
    fetch_tags,
    load_sections,
    resolve_section,
    section_options,
)
from helpers.sections import pair_section
from settings import stage_settings


class CatalogTests(unittest.TestCase):
    def test_paginated_tags_are_deduplicated(self):
        get = Mock(
            side_effect=[
                [
                    dict(id="1", label="Science", slug="science"),
                    dict(id="2", label="Space", slug="space"),
                ],
                [dict(id="2", label="Space", slug="space")],
            ]
        )
        with patch("helpers.section_catalog.time.sleep"):
            tags = fetch_tags(get, page_size=2)
        self.assertEqual([tag["id"] for tag in tags], ["1", "2"])
        self.assertEqual(get.call_args.kwargs["offset"], 2)

    def test_repeating_full_page_is_an_error(self):
        get = Mock(return_value=[dict(id="1", label="Science", slug="science")])
        with (
            patch("helpers.section_catalog.time.sleep"),
            self.assertRaises(RuntimeError),
        ):
            fetch_tags(get, page_size=1)

    def test_catalog_keeps_source_ids_and_old_entries_without_false_label_links(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            get = Mock(return_value={"series": [dict(category="Science")]})
            tags = [
                dict(id="7", label="Science", slug="science"),
                dict(id="8", label="Spaceflight", slug="spaceflight"),
            ]
            with patch("helpers.section_catalog.fetch_tags", return_value=tags):
                discover_sections(root, get)
                discover_sections(root, get)
            science = resolve_section("science", root)
            self.assertEqual(science["kalshi_categories"], ["Science"])
            self.assertEqual(science["polymarket_tags"], [tags[0]])
            raw = next(
                row for row in load_sections(root) if row["key"] == "spaceflight"
            )
            self.assertEqual(raw["kalshi_categories"], [])
            options = {row["value"] for row in section_options(root)}
            self.assertIn("science", options)
            self.assertNotIn("spaceflight", options)
            self.assertEqual(resolve_section("sports", root)["label"], "Sports")
            self.assertEqual(
                pair_section({"section": "spaceflight"}, {}), "spaceflight"
            )

    def test_failed_crawl_does_not_overwrite_saved_catalog(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "sections.json"
            original = '{"sections": []}'
            path.write_text(original)
            with patch("helpers.section_catalog.fetch_tags", side_effect=TimeoutError):
                with self.assertRaises(TimeoutError):
                    discover_sections(root, Mock(return_value={"series": []}))
            self.assertEqual(path.read_text(), original)

    def test_selected_section_uses_source_id_not_a_guessed_api_parameter(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            save_json(
                root / "sections.json",
                {
                    "sections": [
                        dict(
                            key="science",
                            label="Science",
                            kalshi_categories=["Science"],
                            polymarket_tags=[
                                dict(id="7", label="Science", slug="science")
                            ],
                        )
                    ]
                },
            )
            config = SimpleNamespace(data_dir=root, event_limit=10)
            with (
                patch.object(
                    events, "get_json", return_value={"series": [dict(ticker="KXSCI")]}
                ),
                patch.object(events, "collect_exchange", return_value=[]) as collect,
            ):
                events.collect_section_events("science", config)
            self.assertEqual(
                collect.call_args_list[0].kwargs["series_tickers"], {"KXSCI"}
            )
            self.assertEqual(collect.call_args_list[1].kwargs["tag_id"], "7")

    def test_one_source_section_cannot_start_a_cross_exchange_search(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            save_json(
                root / "sections.json",
                {
                    "sections": [
                        dict(
                            key="spaceflight",
                            label="Spaceflight",
                            kalshi_categories=[],
                            polymarket_tags=[dict(id="8", slug="spaceflight")],
                        )
                    ]
                },
            )
            with patch.object(events, "collect_exchange", return_value=[]) as collect:
                with self.assertRaisesRegex(ValueError, "both exchanges"):
                    events.collect_section_events(
                        "spaceflight", SimpleNamespace(data_dir=root, event_limit=10)
                    )
            collect.assert_not_called()


class RefreshTests(unittest.TestCase):
    def test_unequal_event_samples_are_not_truncated_before_matching(self):
        # Stop at DataFrame creation: these metadata fixtures never reach Kafka.
        kalshi = [
            ("open", {"event_ticker": f"unit-{n}", "title": "Unit event"})
            for n in range(10)
        ]
        poly = [
            ("open", {"slug": f"unit-{n}", "title": "Unit event"}) for n in range(3)
        ]
        spark = Mock()
        spark.createDataFrame.side_effect = [
            Mock(),
            Mock(),
            RuntimeError("stop before embedding"),
        ]
        session = Mock()
        session.builder.config.return_value.config.return_value.master.return_value.appName.return_value.config.return_value.getOrCreate.return_value = spark
        config = SimpleNamespace(
            event_limit=10, top_events=2, threshold=0.9, section="Sports"
        )
        with (
            patch.dict(
                "sys.modules",
                {"sentence_transformers": SimpleNamespace(SentenceTransformer=Mock())},
            ),
            patch.object(events, "SparkSession", session),
            patch.object(events, "stage_settings", return_value=config),
            patch.object(events, "collect_section_events", return_value=(kalshi, poly)),
            patch.object(events.sys, "argv", ["events.py", "all"]),
        ):
            with self.assertRaisesRegex(RuntimeError, "stop before embedding"):
                events.main()
        self.assertEqual(
            [len(call.args[0]) for call in spark.createDataFrame.call_args_list[:2]],
            [10, 3],
        )
        spark.stop.assert_called_once()

    def test_startup_seeds_selected_section_once_then_tracks_all_new_sections(self):
        scopes = {}

        def launch(command, **kwargs):
            filename = Path(command[1]).name
            scopes[filename] = kwargs["env"]["BD_SECTION"]
            child = Mock()
            child.poll.return_value = (
                0 if filename in ("events.py", "markets.py", "quotes.py") else None
            )
            child.returncode = child.poll.return_value
            return child

        with (
            tempfile.TemporaryDirectory() as directory,
            patch.object(pipeline, "DATA_DIR", Path(directory)),
            patch.object(pipeline.sys, "argv", ["pipeline.py", "sports"]),
            patch.object(
                pipeline, "worker_environment", return_value={"BD_SECTION": "sports"}
            ),
            patch.object(pipeline, "ensure_topics"),
            patch.object(pipeline, "load_pairs", return_value={"unit-pair": {}}),
            patch.object(pipeline.signal, "signal"),
            patch.object(pipeline.subprocess, "Popen", side_effect=launch),
            patch.object(pipeline.time, "sleep", side_effect=KeyboardInterrupt),
            patch.dict("os.environ", {"BD_RESUME_LIVE": "0"}),
        ):
            with self.assertRaises(KeyboardInterrupt):
                pipeline.main()
        self.assertEqual(scopes["quotes.py"], "sports")
        self.assertEqual(scopes["market_tracker.py"], "all")
        self.assertEqual(scopes["live_quotes.py"], "all")

    def test_refresh_queue_does_not_change_price_topics_or_consumer_groups(self):
        before = {
            stage: vars(stage_settings(stage))
            for stage in ("quotes", "tracker", "live")
        }
        with patch.dict("os.environ", {"BD_REFRESH_MARKETS": "1"}):
            self.assertEqual(
                stage_settings("events").output_topic,
                stage_settings("markets").input_topic,
            )
            self.assertTrue(stage_settings("markets").new_only)
            self.assertEqual(
                before, {stage: vars(stage_settings(stage)) for stage in before}
            )

    def test_refresh_runs_only_metadata_stages_and_leaves_price_cache_untouched(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cache = root / "quote_cache.json"
            cache.write_text("[]")
            with (
                patch.object(discover, "DATA_DIR", root),
                patch.object(discover.sys, "argv", ["discover.py", "markets", "all"]),
                patch.object(discover, "worker_environment", return_value={}),
                patch.object(discover, "ensure_topics"),
                patch.dict("os.environ", {}, clear=False),
                patch.object(discover.subprocess, "run") as run,
            ):
                discover.main()
            self.assertEqual(
                [Path(call.args[0][1]).name for call in run.call_args_list],
                ["events.py", "markets.py"],
            )
            self.assertEqual(cache.read_text(), "[]")

    def test_refresh_runs_without_price_workers_and_repeated_clicks_do_not_duplicate_jobs(
        self,
    ):
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.object(pipeline, "DATA_DIR", Path(directory)),
        ):
            live = pipeline.PipelineJob()
            job = pipeline.DiscoveryJob()
            with patch.object(pipeline.subprocess, "Popen") as launch:
                launch.return_value.poll.return_value = None
                job.start("markets", "all")
                job.start("markets", "all")
                launch.assert_called_once()
                self.assertIsNone(live.process)
                self.assertNotIn("quotes.py", json.dumps(launch.call_args.args[0]))
                self.assertFalse((Path(directory) / "websocket_status.txt").exists())
                live.stop()
                launch.return_value.terminate.assert_not_called()
                launch.return_value.wait.assert_not_called()
                self.assertTrue(job.running)


if __name__ == "__main__":
    unittest.main()
