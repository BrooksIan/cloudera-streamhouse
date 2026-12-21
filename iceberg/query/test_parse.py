"""Host-side tests for the Flink SQL tableau parser."""

import unittest

from server import parse_tableau


SAMPLE = """
[INFO] Execute statement succeeded.

+--------------+-------------------+--------------------------------+-------------------------------+------------+
| appliance_id |           verdict |                       evidence |                    updated_ts |         dt |
+--------------+-------------------+--------------------------------+-------------------------------+------------+
| ICEBERG-SEED |  corridor-blocked | seeded yesterday verdict fo... | 2026-12-20T14:05:00.000+00:00 | 2026-12-20 |
| ICEBERG-SEED | corridor-degraded | seeded yesterday degraded v... | 2026-12-20T16:20:00.000+00:00 | 2026-12-20 |
+--------------+-------------------+--------------------------------+-------------------------------+------------+
2 rows in set
"""


class ParseTableauTest(unittest.TestCase):
    def test_reads_corridor_rows(self) -> None:
        rows = parse_tableau(SAMPLE)
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["appliance_id"], "ICEBERG-SEED")
        self.assertEqual(rows[0]["verdict"], "corridor-blocked")
        self.assertEqual(rows[0]["dt"], "2026-12-20")
        self.assertIn("14:05", rows[0]["updated_ts"])

    def test_empty_when_no_table(self) -> None:
        self.assertEqual(parse_tableau("0 rows in set"), [])


if __name__ == "__main__":
    unittest.main()
