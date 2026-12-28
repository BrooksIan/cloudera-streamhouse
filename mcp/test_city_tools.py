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
            if "/prefix/actions/JamCams_00001.00001" in url:
                return {
                    "ok": True,
                    "lookup": "prefix",
                    "rows": [{
                        "action_id": "act-1",
                        "camera_id": "JamCams_00001.00001",
                        "kind": "camera-stale",
                        "status": "PENDING_APPROVAL",
                    }],
                    "count": 1,
                }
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
        self.assertEqual(row["actionLookup"], "prefix")
        self.assertEqual(row["actionCount"], 1)
        self.assertEqual(row["actions"][0]["action_id"], "act-1")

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

    def test_camera_history_reads_yesterday_without_publishing(self):
        yesterday = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
        seen = {}

        def getter(url, timeout_s=8.0):
            seen["url"] = url
            return {
                "ok": True,
                "headline": f"1 observations for JamCams_00001.01403 on {yesterday}",
                "rows": [{
                    "camera_id": "JamCams_00001.01403",
                    "dt": yesterday,
                    "available": "true",
                }],
            }

        row = city_tools.city_camera_history("JamCams_00001.01403", getter=getter)
        self.assertTrue(row["ok"])
        self.assertEqual(row["source"], "iceberg")
        self.assertEqual(row["day"], yesterday)
        self.assertEqual(row["count"], 1)
        self.assertIn(f"/camera/JamCams_00001.01403?day={yesterday}", seen["url"])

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

    def test_pending_actions_fallback_uses_live_cache(self):
        seen = {}

        def getter(url, timeout_s=8.0):
            seen["url"] = url
            seen["timeout"] = timeout_s
            if url.endswith("/api/agent-events"):
                return {"ok": False}
            return {
                "ok": True,
                "rows": [
                    {"action_id": "a1", "status": "PENDING_APPROVAL", "updated_ts": "2"},
                    {"action_id": "a2", "status": "EXECUTED", "updated_ts": "3"},
                    {"action_id": "a3", "status": "PENDING_APPROVAL", "updated_ts": "1"},
                ],
            }

        payload = city_tools.agent_pending_actions(getter=getter)
        self.assertIn("/tables/actions/live?resolved_limit=40", seen["url"])
        self.assertEqual(seen["timeout"], 8.0)
        self.assertEqual([row["action_id"] for row in payload["actions"]], ["a1", "a3"])
        self.assertEqual(payload["source"], "fluss")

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


class CityWatch(unittest.TestCase):
    def test_road_watch_joins_blind_dead_and_clusters(self):
        def getter(url, timeout_s=8.0):
            if url.endswith("/tables/cameras"):
                return {"ok": True, "rows": [
                    {"camera_id": "JamCams_putney", "common_name": "Putney High St/Lwr Richmond Rd",
                     "available": False, "lat": 51.5000, "lon": -0.1000,
                     "capture_ts": NOW.isoformat()},
                    {"camera_id": "JamCams_cr1", "common_name": "Commercial Rd/Dean Cross St",
                     "available": False, "lat": 51.1000, "lon": -0.1000,
                     "capture_ts": NOW.isoformat()},
                    {"camera_id": "JamCams_cr2", "common_name": "Commercial Rd/Westport St",
                     "available": False, "lat": 51.1010, "lon": -0.1000,
                     "capture_ts": NOW.isoformat()},
                    {"camera_id": "JamCams_fresh", "common_name": "Lee High Rd/Belmont Hill",
                     "available": True, "lat": 51.3000, "lon": -0.1000,
                     "capture_ts": NOW.isoformat()},
                ]}
            if url.endswith("/tables/disruptions"):
                return {"ok": True, "rows": [
                    {"disruption_id": "westbury", "road": "Westbury Avenue", "active": True,
                     "severity": "Moderate", "level_of_interest": "High", "lat": 51.5500, "lon": -0.1000,
                     "comments": "Road is closed due to Thames Water works."},
                    {"disruption_id": "putney", "road": "Putney High Street", "active": True,
                     "severity": "Moderate", "lat": 51.5020, "lon": -0.1000,
                     "comments": "Lane restrictions."},
                    {"disruption_id": "lee", "road": "Lee High Road", "active": True,
                     "severity": "Moderate", "lat": 51.3005, "lon": -0.1000},
                    {"disruption_id": "nocoords", "road": "Mystery Road", "active": True,
                     "severity": "Severe"},
                    {"disruption_id": "inactive", "road": "Closed Yesterday", "active": False,
                     "severity": "Severe", "lat": 53.0, "lon": -0.1},
                ]}
            if url.endswith("/tables/weather"):
                return {"ok": True, "rows": [{"precipitation_mm": 0, "wind_kph": 15}]}
            if url.endswith("/tables/air"):
                return {"ok": True, "rows": [{"forecast_band": "Low"}]}
            return {"ok": False, "error": url}

        report = city_tools.city_road_watch(getter=getter, now=NOW)
        self.assertTrue(report["ok"])
        self.assertEqual([row["disruption_id"] for row in report["blind"]], ["westbury"])
        self.assertEqual(report["on_dead_camera"][0]["disruption_id"], "putney")
        self.assertEqual(report["on_dead_camera"][0]["camera"]["freshness"], "dead")
        self.assertNotIn("lee", [row["disruption_id"] for row in report["on_dead_camera"]])
        self.assertEqual(report["dead_clusters"][0]["road"], "Commercial Rd")
        self.assertEqual(report["dead_clusters"][0]["count"], 2)
        self.assertNotIn("cause", report)

    def test_heavy_rain_is_attached_as_a_cause(self):
        def getter(url, timeout_s=8.0):
            if url.endswith("/tables/cameras"):
                return {"ok": True, "rows": []}
            if url.endswith("/tables/disruptions"):
                return {"ok": True, "rows": []}
            if url.endswith("/tables/weather"):
                return {"ok": True, "rows": [{"precipitation_mm": 2.0, "wind_kph": 10}]}
            if url.endswith("/tables/air"):
                return {"ok": True, "rows": [{"forecast_band": "High"}]}
            return {"ok": False, "error": url}

        report = city_tools.city_road_watch(getter=getter, now=NOW)
        self.assertEqual(report["cause"], "heavy rain")
        self.assertEqual(report["air_band"], "High")

    def test_fleet_counts_follow_the_ossie_sla(self):
        def getter(url, timeout_s=8.0):
            return {"ok": True, "rows": [
                {"camera_id": "JamCams_fresh", "common_name": "Fresh Rd", "available": True,
                 "capture_ts": (NOW - timedelta(minutes=2)).isoformat()},
                {"camera_id": "JamCams_stale", "common_name": "Stale Rd", "available": True,
                 "capture_ts": (NOW - timedelta(minutes=12)).isoformat()},
                {"camera_id": "JamCams_dead", "common_name": "Dead Rd", "available": False,
                 "capture_ts": (NOW - timedelta(minutes=1)).isoformat()},
            ]}

        with mock.patch.dict(os.environ, {"FRESHNESS_SLA_MS": "600000"}, clear=False):
            report = city_tools.city_fleet_freshness(getter=getter, now=NOW)
        self.assertTrue(report["ossieEval"])
        self.assertEqual(report["total"], 3)
        self.assertEqual(report["fresh"], 1)
        self.assertEqual(report["stale"], 1)
        self.assertEqual(report["dead"], 1)
        self.assertEqual(report["sla_breach_count"], 2)
        self.assertEqual(report["fleet_fresh_pct"], 0.3333)
        self.assertEqual(report["ossieModel"], "streamhouse_city")
        self.assertIn("Ossie", report["evidence"])
        self.assertEqual(report["worst"][0]["camera_id"], "JamCams_stale")

    def test_city_metric_uses_evaluated_sql(self):
        def getter(url, timeout_s=8.0):
            if url.endswith("/tables/cameras"):
                return {"ok": True, "rows": [
                    {"camera_id": "JamCams_fresh", "common_name": "Fresh Rd", "available": True,
                     "capture_ts": (NOW - timedelta(minutes=2)).isoformat()},
                    {"camera_id": "JamCams_stale", "common_name": "Stale Rd", "available": True,
                     "capture_ts": (NOW - timedelta(minutes=12)).isoformat()},
                    {"camera_id": "JamCams_dead", "common_name": "Dead Rd", "available": False,
                     "capture_ts": (NOW - timedelta(minutes=1)).isoformat()},
                ]}
            if url.endswith("/tables/docks") or url.endswith("/tables/corridors") or url.endswith("/tables/actions"):
                return {"ok": True, "rows": []}
            return {"ok": False, "error": url}

        with mock.patch.dict(os.environ, {"FRESHNESS_SLA_MS": "600000"}, clear=False):
            live = city_tools.city_metrics(getter=getter, scope="live", now=NOW)
        self.assertTrue(live["ok"], live)
        self.assertEqual(live["values"]["sla_breach_count"], 2)
        self.assertEqual(round(float(live["values"]["fleet_fresh_pct"]), 4), 0.3333)
        self.assertIn("Ossie", live["evidence"])

    def test_mobility_watch_lists_extremes_and_rail(self):
        def getter(url, timeout_s=8.0):
            if url.endswith("/tables/docks"):
                return {"ok": True, "rows": [
                    {"dock_id": "BikePoints_361", "common_name": "Waterloo Station 2",
                     "bikes": 0, "empty_docks": 55, "total_docks": 55},
                    {"dock_id": "BikePoints_494", "common_name": "South Quay East",
                     "bikes": 34, "empty_docks": 0, "total_docks": 34},
                    {"dock_id": "BikePoints_1", "common_name": "Quiet Dock",
                     "bikes": 4, "empty_docks": 6, "total_docks": 10},
                ]}
            if url.endswith("/tables/transit"):
                return {"ok": True, "rows": [
                    {"line_id": "central", "line_name": "Central", "mode": "tube",
                     "status": "Minor Delays", "disrupted": True,
                     "reason": "Central Line: Minor delays due to train cancellations."},
                    {"line_id": "bakerloo", "line_name": "Bakerloo", "mode": "tube",
                     "status": "Good Service", "disrupted": False},
                    {"line_id": "123", "line_name": "123", "mode": "bus",
                     "status": "Special Service", "disrupted": True,
                     "reason": "WESTBURY AVENUE, N22: routes on diversion"},
                ]}
            return {"ok": False, "error": url}

        report = city_tools.city_mobility_watch(getter=getter)
        self.assertEqual(report["extreme_dock_count"], 2)
        self.assertEqual(report["empty_docks"][0]["dock_id"], "BikePoints_361")
        self.assertEqual(report["full_docks"][0]["bikes"], 34)
        self.assertEqual(report["rail"][0]["line_id"], "central")
        self.assertEqual(report["bus_special_count"], 1)
        self.assertIn("WESTBURY", report["bus_reasons"][0]["reason"])


class ToolDispatch(unittest.TestCase):
    def test_listed_tools_match_design(self):
        names = [spec["name"] for spec in city_tools.TOOL_SPECS]
        self.assertEqual(names, [
            "city_camera_state",
            "city_camera_replay",
            "city_camera_history",
            "city_dock_state",
            "city_transit_state",
            "city_road_watch",
            "city_metrics",
            "city_metric",
            "city_fleet_freshness",
            "city_mobility_watch",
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
