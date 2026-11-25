"""Small checks for label evidence and the persisted dashboard record format."""

import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

# Allow this test file to run directly from any working directory.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from events import selected_section
from helpers import kafka
from helpers.kafka import archive_batch, read_records
from helpers.matching import compatible_outcomes
from helpers.sections import pair_section
from markets import canonical_label
from pipeline import PipelineJob


class LabelTests(unittest.TestCase):
    def test_punctuation_does_not_change_label(self):
        self.assertEqual(
            canonical_label("J.B. Pritzker", {}), canonical_label("JB Pritzker", {})
        )

    def test_unicode_letters_are_preserved(self):
        self.assertNotEqual(
            canonical_label("São Paulo", {}), canonical_label("So Paulo", {})
        )

    def test_aliases_resolve_named_variants(self):
        self.assertEqual(
            canonical_label("Man Utd", {"man utd": "manchester united"}),
            canonical_label("Manchester United", {}),
        )

    def test_named_outcome_cannot_match_other(self):
        self.assertFalse(
            compatible_outcomes(
                {"kalshi_yes_label": "Brendan Allen", "polymarket_yes_label": "Other"}
            )
        )
        self.assertTrue(
            compatible_outcomes(
                {"kalshi_yes_label": "Other", "polymarket_yes_label": "Other"}
            )
        )
        self.assertTrue(
            compatible_outcomes(
                {
                    "kalshi_yes_label": "CA Penarol Montevideo",
                    "polymarket_yes_label": "Peñarol",
                }
            )
        )

    def test_empty_labels_stay_empty(self):
        self.assertEqual(canonical_label(None, {}), "")

    def test_bad_archive_record_is_not_written(self):
        # A malformed message must fail before Kafka can acknowledge it.
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(KeyError):
                archive_batch([{}], directory)
            self.assertEqual(list(Path(directory).glob("*.parquet")), [])


class SectionTests(unittest.TestCase):
    def test_saved_pair_section_uses_metadata_not_title(self):
        self.assertEqual(pair_section({"section": "politics"}, {}), "politics")
        self.assertEqual(
            pair_section(
                {"polymarket_event_id": "saved-event"}, {"saved-event": "sports"}
            ),
            "sports",
        )
        self.assertEqual(pair_section({"kalshi_title": "Sports winner"}, {}), "unknown")

    def test_sports_and_politics_positionals(self):
        self.assertEqual(selected_section(["sports"], "Politics"), "Sports")
        self.assertEqual(selected_section(["politics"], "Sports"), "Politics")
        self.assertIsNone(selected_section(["all"], "Sports"))

    def test_default_and_validation(self):
        self.assertEqual(selected_section([], "Sports"), "Sports")
        with self.assertRaises(ValueError):
            selected_section(["unknown"], "Sports")
        with self.assertRaises(ValueError):
            selected_section(["sports", "politics"], "Sports")


class RuntimeTests(unittest.TestCase):
    def timed_consumer(self):
        # Control messages test timing only; no invented market prices are used.
        clock = [0]
        message = Mock()
        message.error.return_value = None
        message.value.return_value = b'{"control": true}'
        message.partition.return_value = 0
        message.offset.return_value = 0
        consumer = Mock()

        def poll(timeout):
            clock[0] += 1
            return message if clock[0] % 4 == 0 else None

        consumer.poll.side_effect = poll
        return clock, consumer

    def test_steady_traffic_does_not_reset_batch_deadline(self):
        clock, consumer = self.timed_consumer()
        with (
            patch("confluent_kafka.Consumer", return_value=consumer),
            patch.object(kafka.time, "monotonic", side_effect=lambda: clock[0]),
        ):
            with read_records("unused", "unused", "unused", 5, 1000) as records:
                self.assertEqual(len(records), 1)
                self.assertEqual(clock[0], 5)
        consumer.commit.assert_called_once()

    def test_shared_consumer_stays_open_between_batches(self):
        clock, consumer = self.timed_consumer()
        with patch.object(kafka.time, "monotonic", side_effect=lambda: clock[0]):
            with read_records("unused", "unused", "unused", 5, 1000, consumer=consumer):
                pass
        consumer.commit.assert_called_once()
        consumer.close.assert_not_called()

    def test_failed_processing_does_not_commit(self):
        clock, consumer = self.timed_consumer()
        with (
            patch("confluent_kafka.Consumer", return_value=consumer),
            patch.object(kafka.time, "monotonic", side_effect=lambda: clock[0]),
        ):
            with self.assertRaises(RuntimeError):
                with read_records("unused", "unused", "unused", 5, 1000):
                    raise RuntimeError("Processing failed")
        consumer.commit.assert_not_called()
        consumer.close.assert_called_once()

    def test_repeated_start_does_not_duplicate_pipeline(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            patch("pipeline.DATA_DIR", Path(directory)),
            patch("pipeline.load_pairs", return_value={"unit-pair": {}}),
        ):
            job = PipelineJob()
            process = Mock()
            process.poll.return_value = None
            with patch("pipeline.subprocess.Popen", return_value=process) as launch:
                job.start("sports")
                job.start("sports")
                launch.assert_called_once()
                self.assertEqual(launch.call_args.args[0][-1], "sports")

    def test_existing_topics_do_not_trigger_an_empty_create_request(self):
        admin = Mock()
        admin.list_topics.return_value.topics = {"matched-events": Mock()}
        with patch("confluent_kafka.admin.AdminClient", return_value=admin):
            kafka.ensure_topics("unused", ["matched-events"], 3)
        admin.create_topics.assert_not_called()

    def test_unknown_section_does_not_start_a_process(self):
        with patch("pipeline.subprocess.Popen") as launch:
            with self.assertRaises(ValueError):
                PipelineJob().start("unknown")
            launch.assert_not_called()


if __name__ == "__main__":
    unittest.main()
