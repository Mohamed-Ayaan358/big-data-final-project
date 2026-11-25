"""Metadata-only fixtures. No test prices or pairs are sent to live Kafka."""

import json
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import quotes
from helpers.live_quotes import load_pairs
from helpers.pair_store import save_matched_pairs

PAIR = dict(
    match_id="unit-pair",
    section="crypto",
    cosine_similarity=0.99,
    kalshi_contract_id="unit-kalshi",
    polymarket_contract_id="unit-yes",
    polymarket_no_token_id="unit-no",
    kalshi_yes_label="Unit outcome",
    polymarket_yes_label="Unit outcome",
)


class PairStoreTests(unittest.TestCase):
    def test_saved_matches_are_available_without_tracker_or_quote_cache(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            save_matched_pairs(root, [PAIR])
            self.assertEqual(load_pairs(root, "crypto"), {PAIR["match_id"]: PAIR})
            self.assertEqual(load_pairs(root, "sports"), {})
            self.assertFalse((root / "tracked_pairs.json").exists())
            self.assertFalse((root / "quote_cache.json").exists())
            self.assertFalse((root / "websocket_status.txt").exists())

    def test_concurrent_batches_and_retries_preserve_one_entry_per_match(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            other = {**PAIR, "match_id": "unit-other", "section": "sports"}
            with ThreadPoolExecutor(max_workers=2) as pool:
                jobs = [
                    pool.submit(save_matched_pairs, root, [pair])
                    for pair in (PAIR, other)
                ]
                for job in jobs:
                    job.result()
            save_matched_pairs(root, [PAIR])
            self.assertEqual(set(load_pairs(root)), {"unit-pair", "unit-other"})
            self.assertEqual(list(root.glob("*.tmp")), [])

    def test_new_tracking_metadata_and_closed_status_take_precedence(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            save_matched_pairs(root, [PAIR])
            path = root / "tracked_pairs.json"
            tracked = {**PAIR, "kalshi_trade_url": "https://kalshi.com/markets/unit"}
            path.write_text(json.dumps({PAIR["match_id"]: tracked}))
            self.assertEqual(load_pairs(root)[PAIR["match_id"]], tracked)
            tracked["tracking_status"] = "closed"
            path.write_text(json.dumps({PAIR["match_id"]: tracked}))
            self.assertEqual(load_pairs(root), {})

    def test_refresh_preserves_legacy_pairs_when_a_later_seed_writes_one_section(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            legacy = {**PAIR, "match_id": "unit-legacy", "section": "sports"}
            tracked = root / "tracked_pairs.json"
            tracked.write_text(json.dumps({legacy["match_id"]: legacy}))
            save_matched_pairs(root, [PAIR])
            tracked.write_text(json.dumps({PAIR["match_id"]: PAIR}))
            self.assertEqual(load_pairs(root, "sports"), {legacy["match_id"]: legacy})
            self.assertEqual(load_pairs(root, "crypto"), {PAIR["match_id"]: PAIR})

    def test_unchanged_quote_seed_reads_offline_matches_even_without_kafka_backlog(
        self,
    ):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            save_matched_pairs(root, [PAIR])
            config = SimpleNamespace(
                data_dir=root,
                broker="unit",
                input_topic="unit",
                group="unit",
                idle_seconds=1,
                max_records=10,
            )
            with (
                patch.dict("os.environ", {"BD_SECTION": "crypto"}),
                patch.object(quotes, "create_consumer"),
                patch.object(quotes, "read_records") as records,
                patch.object(
                    quotes, "process_matches", return_value=([PAIR], {})
                ) as process,
            ):
                records.return_value.__enter__.return_value = []
                quotes.seed_quotes(Mock(), config)
            process.assert_called_once()
            self.assertEqual(process.call_args.args[2], [PAIR])
            self.assertEqual(
                json.loads((root / "tracked_pairs.json").read_text()),
                {PAIR["match_id"]: PAIR},
            )


if __name__ == "__main__":
    unittest.main()
