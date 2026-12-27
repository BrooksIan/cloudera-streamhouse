"""Host-side tests for the Flink SQL tableau parser and history beats."""

import threading
import time
import unittest
from unittest import mock

from server import (
    cache_clear,
    cached,
    parse_tableau,
    postmortem_rows,
    utc_day,
    yesterday_seed_rows,
)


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


class HistoryCacheTest(unittest.TestCase):
    def setUp(self) -> None:
        cache_clear()

    def test_reuses_successful_payload(self) -> None:
        calls = {"n": 0}

        def loader() -> dict[str, object]:
            calls["n"] += 1
            return {"beat": "approval-audit", "rows": [{"decision": "APPROVED"}]}

        first = cached("audit", loader)
        second = cached("audit", loader)
        self.assertEqual(first, second)
        self.assertEqual(calls["n"], 1)

    def test_does_not_cache_loader_errors(self) -> None:
        calls = {"n": 0}

        def loader() -> dict[str, object]:
            calls["n"] += 1
            raise RuntimeError("sql failed")

        with self.assertRaises(RuntimeError):
            cached("audit", loader)
        with self.assertRaises(RuntimeError):
            cached("audit", loader)
        self.assertEqual(calls["n"], 2)

    def test_concurrent_callers_share_one_fill(self) -> None:
        started = threading.Event()
        release = threading.Event()
        calls = {"n": 0}
        results: list[object] = []

        def loader() -> dict[str, object]:
            calls["n"] += 1
            started.set()
            self.assertTrue(release.wait(2))
            return {"beat": "approval-audit", "rows": [{"decision": "APPROVED"}]}

        def worker() -> None:
            results.append(cached("audit", loader))

        first = threading.Thread(target=worker)
        second = threading.Thread(target=worker)
        first.start()
        self.assertTrue(started.wait(1))
        second.start()
        time.sleep(0.05)
        release.set()
        first.join(2)
        second.join(2)
        self.assertEqual(calls["n"], 1)
        self.assertEqual(len(results), 2)
        self.assertEqual(results[0], results[1])


class PostmortemSeedTest(unittest.TestCase):
    def test_seed_query_uses_utc_yesterday(self) -> None:
        seen: dict[str, str] = {}

        def fake_sql(select_sql: str) -> list[dict[str, str]]:
            seen["sql"] = select_sql
            return []

        with mock.patch("server.run_sql", side_effect=fake_sql):
            yesterday_seed_rows()

        yesterday = utc_day(-1)
        self.assertIn(f"dt = '{yesterday}'", seen["sql"])
        self.assertIn("appliance_id = 'ICEBERG-SEED'", seen["sql"])

    def test_prefers_yesterday_1405_seed_over_newer_block(self) -> None:
        yesterday = utc_day(-1)
        seed = [{
            "appliance_id": "ICEBERG-SEED",
            "verdict": "corridor-blocked",
            "evidence": "seeded yesterday verdict for time-travel demo",
            "updated_ts": f"{yesterday}T14:05:00.000+00:00",
            "dt": yesterday,
        }]
        recent = [{
            "appliance_id": "A222",
            "verdict": "corridor-blocked",
            "evidence": "live works",
            "updated_ts": f"{utc_day(0)}T00:14:00.000+00:00",
            "dt": utc_day(0),
        }]

        with mock.patch("server.yesterday_seed_rows", return_value=seed), mock.patch(
            "server.corridor_rows", return_value=recent
        ):
            payload = postmortem_rows()

        rows = payload.get("rows") or []
        headline = str(payload.get("headline") or "")
        self.assertEqual(payload.get("beat"), "corridor-postmortem")
        self.assertEqual(payload.get("yesterday"), yesterday)
        self.assertIn("14:05", headline)
        self.assertTrue(
            any(
                row.get("appliance_id") == "ICEBERG-SEED"
                and "14:05" in (row.get("updated_ts") or "")
                for row in rows
            )
        )
        self.assertTrue(headline.startswith("ICEBERG-SEED was corridor-blocked"))


if __name__ == "__main__":
    unittest.main()
