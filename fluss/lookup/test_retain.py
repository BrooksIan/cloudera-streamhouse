"""Host-side tests for Fluss PK retention helpers."""

import unittest
from datetime import datetime, timedelta, timezone

from retain import (
    action_ids_to_drop,
    changelog_change_name,
    gps_expired,
    incident_expired,
    prefix_action_key,
)


NOW = datetime(2026, 12, 24, 22, 0, tzinfo=timezone.utc)
NOW_MS = NOW.timestamp() * 1000


class RetainTest(unittest.TestCase):
    def test_gps_expires_after_three_minutes(self) -> None:
        fresh = {"timestamp": (NOW - timedelta(minutes=2)).isoformat()}
        stale = {"timestamp": (NOW - timedelta(minutes=4)).isoformat()}
        self.assertFalse(gps_expired(fresh, NOW_MS))
        self.assertTrue(gps_expired(stale, NOW_MS))
        self.assertTrue(gps_expired({}, NOW_MS))

    def test_resolved_incident_expires_after_ten_minutes(self) -> None:
        open_row = {"status": "open", "opened_at": (NOW - timedelta(hours=2)).isoformat()}
        recent = {
            "status": "resolved",
            "resolved_at": (NOW - timedelta(minutes=4)).isoformat(),
        }
        old = {
            "status": "resolved",
            "resolved_at": (NOW - timedelta(minutes=12)).isoformat(),
        }
        self.assertFalse(incident_expired(open_row, NOW_MS))
        self.assertFalse(incident_expired(recent, NOW_MS))
        self.assertTrue(incident_expired(old, NOW_MS))

    def test_action_drop_keeps_recent_pending_and_newest_resolved(self) -> None:
        rows = [
            {
                "action_id": "pending-new",
                "status": "PENDING_APPROVAL",
                "updated_ts": (NOW - timedelta(minutes=5)).isoformat(),
            },
            {
                "action_id": "pending-old",
                "status": "PENDING_APPROVAL",
                "updated_ts": (NOW - timedelta(hours=8)).isoformat(),
            },
            {
                "action_id": "pending-stale-rank",
                "status": "PENDING_APPROVAL",
                "updated_ts": (NOW - timedelta(hours=9)).isoformat(),
            },
            {
                "action_id": "resolved-new",
                "status": "EXECUTED",
                "updated_ts": (NOW - timedelta(minutes=1)).isoformat(),
            },
            {
                "action_id": "resolved-old",
                "status": "EXECUTED",
                "updated_ts": (NOW - timedelta(hours=2)).isoformat(),
            },
        ]
        dropped = set(action_ids_to_drop(rows, NOW_MS, pending_keep=2, resolved_keep=1))
        self.assertEqual(dropped, {"pending-stale-rank", "resolved-old"})
        kept_by_age = set(action_ids_to_drop(rows, NOW_MS, pending_keep=0, resolved_keep=1))
        self.assertEqual(kept_by_age, {"pending-old", "pending-stale-rank", "resolved-old"})

    def test_prefix_action_key_needs_entity_and_action(self) -> None:
        self.assertEqual(
            prefix_action_key({"camera_id": "JamCams_1", "action_id": "act-1"}),
            ("JamCams_1", "act-1"),
        )
        self.assertIsNone(prefix_action_key({"action_id": "act-1"}))
        self.assertIsNone(prefix_action_key({"camera_id": "JamCams_1"}))

    def test_changelog_change_names_match_fluss_images(self) -> None:
        self.assertEqual(changelog_change_name("+I"), "insert")
        self.assertEqual(changelog_change_name("-U"), "update_before")
        self.assertEqual(changelog_change_name("+U"), "update_after")
        self.assertEqual(changelog_change_name("-D"), "delete")


if __name__ == "__main__":
    unittest.main()
