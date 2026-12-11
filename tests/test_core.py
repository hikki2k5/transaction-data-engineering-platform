"""Fast DE unit tests; actual services are exercised separately by manage.py."""
from collections import Counter
from decimal import Decimal
from pathlib import Path
import sys
import unittest
from unittest.mock import MagicMock

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "producer"), str(ROOT / "pipelines/spark-streaming"),
               str(ROOT / "pipelines/spark-streaming/tests"), str(ROOT / "pipelines/data-quality"), str(ROOT / "scripts")]
from test_validation import TransactionValidationTest  # Reuse original six tests.
from transactions import messages, valid_event
from transaction_streaming_job import error_reason_for_payload
from check_feature_tables import assert_feature_table_quality
from inspect_pipeline import expected_features


class FixtureTests(unittest.TestCase):
    def test_deterministic_valid_and_invalid_fixtures(self):
        rows = list(messages(100, 12, 5, "unit"))
        self.assertEqual(rows, list(messages(100, 12, 5, "unit")))
        self.assertEqual(len(rows), 117)
        for payload, valid in rows:
            self.assertEqual(error_reason_for_payload(payload) is None, valid, payload)

    def test_duplicates_are_exact_replays(self):
        counts = Counter(payload for payload, valid in messages(20, 6, 5, "unit") if valid)
        self.assertEqual(len(counts), 20)
        self.assertEqual(sum(counts.values()), 25)

    def test_feature_reference_windows(self):
        rows = [valid_event(i, "unit") for i in (0, 20, 40, 80)]
        actual = expected_features(rows)["user-00"]
        self.assertEqual(actual["tx_count_5min"], 1)
        self.assertEqual(actual["tx_count_1h"], 3)
        self.assertEqual(actual["tx_count_24h"], 4)
        self.assertEqual(actual["spend_24h"], Decimal("541.00"))

    def test_quality_reports_failures(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = (1,)
        with self.assertRaises(AssertionError):
            assert_feature_table_quality(connection)
        self.assertEqual(cursor.execute.call_count, 5)

    def test_quality_passes_clean_counts(self):
        connection = MagicMock()
        connection.cursor.return_value.__enter__.return_value.fetchone.return_value = (0,)
        assert_feature_table_quality(connection)


if __name__ == "__main__":
    unittest.main()
