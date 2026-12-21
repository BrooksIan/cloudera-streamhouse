import unittest
from datetime import datetime, timezone

import replay


NOW = datetime(2026, 12, 21, 18, 0, tzinfo=timezone.utc)


def row(day: str, ingested: str, capture: str, available: str = "true") -> dict:
    return {
        "camera_id": "JamCams_00001.01403",
        "common_name": "A10",
        "available": available,
        "capture_ts": capture,
        "ingested_at": ingested,
        "dt": day,
    }


class Replay(unittest.TestCase):
    def test_prefers_yesterday_and_cites_ossie(self):
        rows = [
            row("2026-12-21", "2026-12-21 12:00:00", "2026-12-21 11:58:00"),
            row("2026-12-20", "2026-12-20 14:10:00", "2026-12-20 13:00:00"),
            row("2026-12-20", "2026-12-20 09:00:00", "2026-12-20 08:50:00"),
        ]
        result = replay.replay_action(rows, 600_000, "streamhouse_city", now=NOW)
        self.assertTrue(result["ok"])
        self.assertEqual(result["replay_day"], "2026-12-20")
        self.assertEqual(result["freshness"], "stale")
        self.assertIn("Ossie streamhouse_city", result["evidence"])
        action = result["action"]
        self.assertEqual(action["kind"], "replay-freshness")
        self.assertEqual(action["status"], "PENDING_APPROVAL")
        self.assertTrue(action["action_id"].startswith("replay-"))
        self.assertIn("14:10:00", action["evidence"])

    def test_fresh_observation_still_emits_a_proposal(self):
        rows = [row("2026-12-21", "2026-12-21 12:05:00", "2026-12-21 12:00:00")]
        result = replay.replay_action(rows, 600_000, "streamhouse_city", now=NOW)
        self.assertEqual(result["freshness"], "fresh")
        self.assertEqual(result["action"]["kind"], "replay-freshness")

    def test_unavailable_is_dead(self):
        rows = [row("2026-12-20", "2026-12-20 14:00:00", "2026-12-20 13:59:00", available="false")]
        result = replay.replay_action(rows, 600_000, "streamhouse_city", now=NOW)
        self.assertEqual(result["freshness"], "dead")

    def test_empty_history(self):
        result = replay.replay_action([], 600_000, "streamhouse_city", now=NOW)
        self.assertFalse(result["ok"])


if __name__ == "__main__":
    unittest.main()
