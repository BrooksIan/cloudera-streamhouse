import unittest

import planner
import skills


def fake_caller(payload):
    def caller(tool, arguments, timeout_s):
        caller.seen = (tool, arguments, timeout_s)
        body = dict(payload)
        body["tool"] = tool
        return body

    caller.seen = None
    return caller


class Plan(unittest.TestCase):
    def test_camera_question_cites_ossie_freshness(self):
        caller = fake_caller({
            "ok": True,
            "camera_id": "JamCams_00001.01403",
            "common_name": "A10",
            "freshness": "stale",
            "ossieModel": "streamhouse_city",
            "evidence": "JamCams_00001.01403 freshness=stale SLA fresh≤600000ms from Ossie streamhouse_city",
        })
        result = planner.ask("What is the freshness of JamCams_00001.01403?", caller=caller)
        self.assertEqual(caller.seen[0], "city_camera_state")
        self.assertEqual(caller.seen[1]["camera_id"], "JamCams_00001.01403")
        self.assertTrue(result["citesOssie"])
        self.assertIn("stale", result["answer"])
        self.assertIn("Ossie", result["answer"])
        self.assertEqual(result["ossieModel"], "streamhouse_city")
        self.assertEqual(result["skill"], "ask-camera")
        self.assertTrue(skills.skills_ready())
        self.assertIn("city_camera_state", skills.skill_text("ask-camera"))
        self.assertIn("city_road_watch", skills.skill_text("ask-city"))

    def test_answer_cites_the_allow_policy(self):
        caller = fake_caller({
            "ok": True,
            "camera_id": "JamCams_00001.01403",
            "common_name": "A10",
            "freshness": "fresh",
            "ossieModel": "streamhouse_city",
            "evidence": "freshness=fresh from Ossie streamhouse_city",
            "governance": {"allow": True, "effect": "allow", "policy_id": "city-current-read"},
        })
        result = planner.ask("What is the freshness of JamCams_00001.01403?", caller=caller)
        self.assertIn("Policy city-current-read allow", result["answer"])
        self.assertEqual(result["governance"]["policy_id"], "city-current-read")

    def test_replay_question_uses_history_tool(self):
        caller = fake_caller({
            "ok": True,
            "camera_id": "JamCams_00001.01403",
            "freshness": "stale",
            "replay_day": "2026-12-20",
            "ossieModel": "streamhouse_city",
            "evidence": "freshness=stale SLA fresh≤600000ms from Ossie streamhouse_city",
            "write_path": "iceberg camera observations → detector → agent.actions + fluss_agent_action",
            "action": {"action_id": "replay-abc123", "status": "PENDING_APPROVAL"},
        })
        result = planner.ask(
            "Replay yesterday's freshness of JamCams_00001.01403",
            caller=caller,
        )
        self.assertEqual(caller.seen[0], "city_camera_replay")
        self.assertEqual(result["skill"], "ask-city")
        self.assertEqual(caller.seen[2], 360.0)
        self.assertTrue(result["citesOssie"])
        self.assertEqual(result["action_id"], "replay-abc123")
        self.assertIn("agent.actions", result["write_path"])

    def test_bakerloo_question_is_transit_not_corridor(self):
        caller = fake_caller({
            "ok": True,
            "line_id": "bakerloo",
            "line_name": "Bakerloo",
            "status": "Minor Delays",
            "disrupted": True,
            "reason": "signal failure",
        })
        result = planner.ask("Is the bakerloo line blocked?", caller=caller)
        self.assertEqual(caller.seen[0], "city_transit_state")
        self.assertEqual(caller.seen[1]["line_id"], "bakerloo")
        self.assertIn("Minor Delays", result["answer"])
        self.assertIn("signal failure", result["answer"])

    def test_bus_route_needs_the_word_bus(self):
        caller = fake_caller({
            "ok": True,
            "line_id": "214",
            "line_name": "214",
            "status": "Good Service",
            "disrupted": False,
        })
        result = planner.ask("What is the status of bus 214?", caller=caller)
        self.assertEqual(caller.seen[1]["line_id"], "214")
        self.assertIn("Good Service", result["answer"])

    def test_road_fleet_and_mobility_questions(self):
        caller = fake_caller({
            "ok": True,
            "blind": [{"road": "Westbury Avenue"}],
            "on_dead_camera": [{
                "road": "Putney High Street",
                "camera": {"common_name": "Putney High St/Lwr Richmond Rd", "freshness": "dead"},
            }],
            "dead_clusters": [{"road": "Commercial Rd", "count": 4}],
        })
        result = planner.ask("Which roads are closed with no camera?", caller=caller)
        self.assertEqual(caller.seen[0], "city_road_watch")
        self.assertEqual(result["skill"], "ask-city")
        self.assertIn("Westbury Avenue", result["answer"])
        self.assertIn("Commercial Rd", result["answer"])

        caller = fake_caller({
            "ok": True,
            "total": 889,
            "sla_breach_count": 120,
            "fleet_fresh_pct": 0.865,
            "ossieModel": "streamhouse_city",
            "evidence": "SLA fresh≤600000ms from Ossie streamhouse_city",
            "worst": [{"common_name": "Burdett Rd", "freshness": "dead"}],
        })
        result = planner.ask("Which cameras breach the SLA right now?", caller=caller)
        self.assertEqual(caller.seen[0], "city_fleet_freshness")
        self.assertTrue(result["citesOssie"])
        self.assertIn("120", result["answer"])

        caller = fake_caller({
            "ok": True,
            "name": "fleet_fresh_pct",
            "value": 0.865,
            "ossieModel": "streamhouse_city",
            "evidence": "fleet_fresh_pct=0.865 from Ossie streamhouse_city metric SQL",
        })
        result = planner.ask("What is fleet_fresh_pct?", caller=caller)
        self.assertEqual(caller.seen[0], "city_metric")
        self.assertEqual(caller.seen[1]["name"], "fleet_fresh_pct")
        self.assertTrue(result["citesOssie"])
        self.assertIn("86.5%", result["answer"])

        caller = fake_caller({
            "ok": True,
            "name": "fleet_fresh_pct",
            "value": 0.865,
            "ossieModel": "streamhouse_city",
            "evidence": "fleet_fresh_pct=0.865 from Ossie streamhouse_city metric SQL",
        })
        result = planner.ask("sla compliance", caller=caller)
        self.assertEqual(caller.seen[0], "city_metric")
        caller = fake_caller({
            "ok": True,
            "total": 889,
            "sla_breach_count": 120,
            "fleet_fresh_pct": 0.865,
            "ossieModel": "streamhouse_city",
            "evidence": "SLA fresh≤600000ms from Ossie streamhouse_city",
            "worst": [],
        })
        result = planner.ask("jamcams", caller=caller)
        self.assertEqual(caller.seen[0], "city_fleet_freshness")

        caller = fake_caller({
            "ok": True,
            "extreme_dock_count": 40,
            "empty_docks": [{"common_name": "Waterloo Station 2", "bikes": 0, "total_docks": 55}],
            "rail": [{"line_name": "Central", "status": "Minor Delays"}],
            "bus_special_count": 95,
        })
        result = planner.ask("Which docks are empty?", caller=caller)
        self.assertEqual(caller.seen[0], "city_mobility_watch")
        self.assertIn("Waterloo Station 2", result["answer"])
        result = planner.ask("Which lines are disrupted?", caller=caller)
        self.assertEqual(caller.seen[0], "city_mobility_watch")

    def test_corridor_question(self):
        caller = fake_caller({
            "ok": True,
            "headline": "ICEBERG-SEED was corridor-blocked at 14:05",
        })
        result = planner.ask("Why was the corridor blocked at 14:05?", caller=caller)
        self.assertEqual(caller.seen[0], "city_corridor_history")
        self.assertEqual(caller.seen[1]["as_of"], "14:05")
        self.assertIn("14:05", result["answer"])

    def test_approve_goes_through_decide(self):
        caller = fake_caller({
            "ok": True,
            "action_id": "act-1",
            "decision": "APPROVED",
            "write_path": "bff → agent.control → executor → agent.audit",
        })
        result = planner.ask("approve act-1", caller=caller)
        self.assertEqual(caller.seen[0], "agent_decide")
        self.assertNotIn("skill", result)
        self.assertTrue(caller.seen[1]["approve"])
        self.assertIn("agent.audit", result["answer"])

    def test_reject(self):
        caller = fake_caller({
            "ok": True,
            "action_id": "dock-9",
            "decision": "REJECTED",
            "write_path": "agent.audit",
        })
        result = planner.ask("reject dock-9", caller=caller)
        self.assertFalse(caller.seen[1]["approve"])
        self.assertEqual(result["decision"], "REJECTED")

    def test_unknown_question_does_not_call_a_tool(self):
        def caller(tool, arguments, timeout_s):
            raise AssertionError("should not call")

        result = planner.ask("hello", caller=caller)
        self.assertFalse(result["ok"])
        self.assertIn("JamCams_", result["error"])


if __name__ == "__main__":
    unittest.main()
