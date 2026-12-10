"""Offline checks using generated Parquet files and in-memory API responses."""

from datetime import date, datetime, timezone
import io
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

import perps_history as perps
import pmdata_public as pmdata


class PublicInputsTest(unittest.TestCase):
    def test_sample_cache_and_utc_conversion(self):
        local = datetime(2000, 1, 1)
        row = dict.fromkeys(pmdata.L2_COLUMNS)
        row.update(market_slug="example-market", event_type="book", timestamp=local, local_timestamp=local)
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "pmdata-l2-sample.parquet"
            pq.write_table(pa.Table.from_pylist([row]), path)
            with patch.object(pmdata, "_download", side_effect=AssertionError("unexpected download")):
                self.assertEqual(pmdata.download_sample(temp), path)
            result, = pmdata.iter_l2_rows(path)
            self.assertEqual(result["timestamp"], local.replace(tzinfo=timezone.utc))
            self.assertEqual(pmdata._l2_summary(path)["events"], {"book": 1})

    def test_catalog_bounds(self):
        table = pa.Table.from_pylist([{
            "market_slug": "example-market", "record_start": datetime(2000, 1, 1),
            "record_end": datetime(2000, 1, 2), "yes_outcome": "A", "no_outcome": "B", "series": "example",
        }])
        data = io.BytesIO()
        pq.write_table(table, data)
        data.seek(0)
        with patch.object(pmdata, "_CatalogReader", return_value=data):
            inside, outside, missing = pmdata.catalog_coverage([
                ("example-market", date(2000, 1, 1)),
                ("example-market", date(2000, 1, 3)),
                ("another-market", date(2000, 1, 1)),
            ])
        self.assertTrue(inside["in_recorded_date_range"])
        self.assertTrue(outside["catalogued"])
        self.assertFalse(outside["in_recorded_date_range"])
        self.assertFalse(missing["catalogued"])

    def test_marks_split_pages_and_exclude_end(self):
        minute = perps.MINUTE
        requests = []

        def fake(endpoint, **params):
            start = params["start_timestamp"]
            end = params["end_timestamp"]
            requests.append((start, end))
            if end - start > minute:
                return {"more": True}
            return {"more": False, "data": [[end, 10], [start, 10]]}

        result = perps.history("mark-history", "example", 0, 2 * minute, fetch=fake)
        self.assertEqual(requests, [(0, 2 * minute), (0, minute), (minute, 2 * minute)])
        self.assertEqual(result, [[0, 10], [minute, 10]])

    def test_funding_uses_inclusive_api_end(self):
        def fake(endpoint, **params):
            self.assertNotIn("interval", params)
            self.assertEqual(params["end_timestamp"], perps.MINUTE - 1)
            return {"more": False, "data": [{"timestamp": 5, "rate": 0}]}

        self.assertEqual(perps.history("funding", "example", 0, perps.MINUTE, fetch=fake),
                         [{"timestamp": 5, "rate": 0}])

    def test_conflicting_history_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "Conflicting duplicate"):
            perps.ordered_unique([[0, 1], [0, 2]], lambda row: row[0], 0, perps.MINUTE)


if __name__ == "__main__":
    unittest.main()
