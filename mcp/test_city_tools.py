import os
import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock

import city_tools


NOW = datetime(2026, 12, 21, 15, 0, tzinfo=timezone.utc)


class Freshness(unittest.TestCase):
    def test_fresh_stale_dead_follow_ossie_sla(self):
        with mock.patch.dict(os.environ, {"FRESHNESS_SLA_MS": "600000"}, clear=False):
            fresh = city_tools.freshness_for(
                {"camera_id": "JamCams_1", "available": True,
                 "capture_ts": (NOW - timedelta(minutes=2)).isoformat()},
                now=NOW,
            )
            stale = city_tools.freshness_for(
                {"camera_id": "JamCams_1", "available": True,
                 "capture_ts": (NOW - timedelta(minutes=12)).isoformat()},
                now=NOW,
            )
            dead = city_tools.freshness_for(
                {"camera_id": "JamCams_1", "available": False,
                 "capture_ts": (NOW - timedelta(minutes=1)).isoformat()},
                now=NOW,
            )
        self.assertEqual(fresh["freshness"], "fresh")
        self.assertEqual(stale["freshness"], "stale")
        self.assertEqual(dead["freshness"], "dead")
        self.assertIn("Ossie", fresh["evidence"])
        self.assertEqual(fresh["freshnessSlaMs"], 600000)


class Lookups(unittest.TestCase):
    def test_camera_lookup_cites_freshness(self):
        def getter(url, timeout_s=8.0):
            self.assertIn("/tables/cameras/JamCams_00001.00001", url)
            return {
                "ok": True,
                "camera_id": "JamCams_00001.00001",
                "common_name": "A1",
                "available": True,
                "capture_ts": datetime.now(timezone.utc).isoformat(),
            }

        row = city_tools.city_camera_state("JamCams_00001.00001", getter=getter)
        self.assertTrue(row["ok"])
        self.assertEqual(row["source"], "fluss")
        self.assertIn(row["freshness"], ("fresh", "stale", "dead"))
        self.assertIn("capture_ts", row["evidence"])

    def test_rejects_bad_camera_id(self):
        row = city_tools.city_camera_state("no spaces allowed")
        self.assertFalse(row["ok"])

    def test_replay_publishes_one_historical_proposal(self):
        yesterday = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
        seen = {}

        def getter(url, timeout_s=8.0):
            self.assertIn("/camera/JamCams_00001.01403", url)
            self.assertIn(f"day={yesterday}", url)
            return {
                "ok": True,
                "rows": [{
                    "camera_id": "JamCams_00001.01403",
                    "common_name": "A10",
                    "available": "true",
                    "capture_ts": f"{yesterday} 13:00:00",
                    "ingested_at": f"{yesterday} 14:10:00",
                    "dt": yesterday,
                }],
            }

        def poster(url, body, timeout_s=8.0):
            seen["url"] = url
            seen["body"] = body
            return {"ok": True}

        row = city_tools.city_camera_replay(
            "JamCams_00001.01403", getter=getter, poster=poster,
        )
        self.assertTrue(row["ok"])
        self.assertEqual(row["freshness"], "stale")
        self.assertEqual(row["replay_day"], yesterday)
        self.assertIn("Ossie", row["evidence"])
        self.assertTrue(seen["url"].endswith("/api/agent-actions/replay"))
        self.assertEqual(seen["body"]["action"]["kind"], "replay-freshness")
        self.assertNotIn("jamcam.observations", row["write_path"])

    def test_dock_and_transit_point_lookups(self):
        def getter(url, timeout_s=8.0):
            if "/tables/docks/BikePoints_1" in url:
                return {"ok": True, "dock_id": "BikePoints_1", "available": True}
            if "/tables/transit/bakerloo" in url:
                return {"ok": True, "line_id": "bakerloo", "status": "Good Service"}
            return {"ok": False, "error": url}

        dock = city_tools.city_dock_state("BikePoints_1", getter=getter)
        line = city_tools.city_transit_state("bakerloo", getter=getter)
        self.assertEqual(dock["table"], "docks")
        self.assertEqual(line["line_id"], "bakerloo")


class HistoryAndHitl(unittest.TestCase):
    def test_corridor_history_filters_segment_and_as_of(self):
        def getter(url, timeout_s=8.0):
            self.assertIn("/corridor/postmortem", url)
            return {
                "ok": True,
                "beat": "corridor-postmortem",
                "headline": "seed",
                "rows": [
                    {"appliance_id": "ICEBERG-SEED", "verdict": "corridor-blocked",
                     "updated_ts": "2026-12-20 14:05:00", "evidence": "closure", "dt": "2026-12-20"},
                    {"appliance_id": "APP-2", "verdict": "corridor-clear",
                     "updated_ts": "2026-12-21 09:00:00", "evidence": "ok", "dt": "2026-12-21"},
                ],
            }

        payload = city_tools.city_corridor_history("ICEBERG-SEED", "14:05", getter=getter)
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["count"], 1)
        self.assertIn("14:05", payload["headline"])

    def test_pending_actions_skip_superseded(self):
        def getter(url, timeout_s=8.0):
            return {
                "ok": True,
                "hitlEnforced": True,
                "actions": [
                    {"action_id": "a1", "status": "PENDING_APPROVAL"},
                    {"action_id": "a2", "status": "PENDING_APPROVAL", "superseded_by": "a3"},
                    {"action_id": "a3", "status": "EXECUTED"},
                ],
            }

        payload = city_tools.agent_pending_actions(getter=getter)
        self.assertEqual([row["action_id"] for row in payload["actions"]], ["a1"])

    def test_decide_posts_to_bff_hitl_gate(self):
        posted = {}

        def poster(url, body, timeout_s=8.0):
            posted["url"] = url
            posted["body"] = body
            return {"ok": True, "decision": body["decision"], "action_id": "act-1"}

        result = city_tools.agent_decide("act-1", True, "stale camera confirmed", poster=poster)
        self.assertTrue(result["ok"])
        self.assertIn("/api/agent-actions/act-1/decision", posted["url"])
        self.assertEqual(posted["body"]["decision"], "APPROVED")
        self.assertTrue(posted["body"]["actor"].startswith("mcp-host"))
        self.assertIn("agent.audit", result["write_path"])

    def test_decide_reject(self):
        def poster(url, body, timeout_s=8.0):
            return {"ok": True, "decision": body["decision"]}

        result = city_tools.agent_decide("act-1", False, poster=poster)
        self.assertEqual(result["decision"], "REJECTED")

    def test_audit_tail_limits_rows(self):
        def getter(url, timeout_s=8.0):
            return {
                "ok": True,
                "rows": [{"action_id": f"a{i}", "decision": "APPROVED"} for i in range(10)],
            }

        payload = city_tools.agent_audit_tail(3, getter=getter)
        self.assertEqual(payload["count"], 3)


class ToolDispatch(unittest.TestCase):
    def test_listed_tools_match_design(self):
        names = [spec["name"] for spec in city_tools.TOOL_SPECS]
        self.assertEqual(names, [
            "city_camera_state",
            "city_camera_replay",
            "city_dock_state",
            "city_transit_state",
            "city_corridor_history",
            "agent_pending_actions",
            "agent_decide",
            "agent_audit_tail",
        ])

    def test_unknown_tool(self):
        payload = city_tools.call_tool("drop_table", {})
        self.assertFalse(payload["ok"])
        self.assertEqual(payload["governance"]["policy_id"], "deny-default")
        self.assertFalse(payload["governance"]["allow"])


if __name__ == "__main__":
    unittest.main()
