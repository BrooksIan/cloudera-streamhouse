import json
import os
import tempfile
import unittest

import audit_memory
import city_skill
import openai_stub
import risk_score


class SkillPackTest(unittest.TestCase):
    def test_skill_packages_ossie_and_hitl(self):
        text = city_skill.skill_text()
        self.assertIn("streamhouse_city", text)
        self.assertIn("PENDING_APPROVAL", text)
        self.assertIn("Do not approve or reject", text)
        self.assertIn("600000", text)
        self.assertIn("advisory", text)
        self.assertIn("visually blind", text)
        self.assertIn("lookup_vision", text)
        self.assertTrue(city_skill.skill_file().is_file())
        prompt = city_skill.skill_instructions()
        self.assertIn("advisory", prompt)
        self.assertIn("PENDING_APPROVAL", prompt)
        self.assertTrue(city_skill.skills_ready())
        self.assertEqual(
            city_skill.skill_names_for_domain("camera"),
            (
                "city-ops", "camera-ops", "corridor-ops", "history-ops", "mcp-read",
                "road-watch", "fleet-freshness", "audit-context",
            ),
        )
        self.assertEqual(
            city_skill.skill_names_for_domain("emergency"),
            ("city-ops", "corridor-ops", "history-ops", "road-watch"),
        )
        self.assertIn("lookup_camera", city_skill.skill_text("camera-ops"))
        self.assertIn("lookup_vision", city_skill.skill_text("corridor-ops"))
        self.assertIn("lookup_dock", city_skill.skill_text("mobility-ops"))
        self.assertIn("lookup_journey", city_skill.skill_text("transit-ops"))
        self.assertIn("lookup_camera_history", city_skill.skill_text("history-ops"))
        self.assertIn("city_camera_state", city_skill.skill_text("mcp-read"))
        self.assertIn("agent_decide", city_skill.skill_text("mcp-read"))
        self.assertIn("city_road_watch", city_skill.skill_text("road-watch"))
        self.assertIn("blind_count", city_skill.skill_text("road-watch"))
        self.assertIn("city_fleet_freshness", city_skill.skill_text("fleet-freshness"))
        self.assertIn("sla_breach_count", city_skill.skill_text("fleet-freshness"))
        self.assertIn("agent_pending_actions", city_skill.skill_text("audit-context"))
        self.assertIn("agent_audit_tail", city_skill.skill_text("audit-context"))
        self.assertIn("agent_decide", city_skill.skill_text("audit-context"))
        self.assertIn("Camera-ops Skill", city_skill.skill_instructions("camera"))
        self.assertIn("Corridor-ops Skill", city_skill.skill_instructions("emergency"))
        self.assertIn("history-ops", city_skill.SKILL_NAMES)
        self.assertIn("mcp-read", city_skill.SKILL_NAMES)
        self.assertIn("road-watch", city_skill.SKILL_NAMES)
        self.assertIn("fleet-freshness", city_skill.SKILL_NAMES)
        self.assertIn("audit-context", city_skill.SKILL_NAMES)


class RiskScoreTest(unittest.TestCase):
    def test_corridor_blocked_is_high(self):
        risk = risk_score.local_risk({
            "kind": "corridor-blocked",
            "evidence": json.dumps({"vision": {"label": "queued"}}),
        })
        self.assertEqual(risk["label"], "high")
        self.assertEqual(risk["score"], 2.0)

    def test_stale_camera_is_low(self):
        risk = risk_score.local_risk({"kind": "camera-stale", "evidence": "{}"})
        self.assertEqual(risk["label"], "low")

    def test_stub_decision_returns_typed_score(self):
        payload = openai_stub.decide({
            "model": "streamhouse-react-stub",
            "input": "kind=corridor-blocked vision=queued",
            "questions": [{"name": "risk", "type": "score"}],
        })
        answer = payload["answers"][0]
        self.assertEqual(answer["type"], "score")
        self.assertEqual(answer["score"], 2.0)
        self.assertEqual(answer["name"], "risk")

    def test_stub_embeddings_are_normalized(self):
        payload = openai_stub.embed({"input": "officer approved corridor reroute"})
        vector = payload["data"][0]["embedding"]
        self.assertEqual(len(vector), audit_memory.DIM)
        self.assertAlmostEqual(sum(v * v for v in vector), 1.0, places=5)


class AuditMemoryTest(unittest.TestCase):
    def setUp(self):
        self._dir = tempfile.TemporaryDirectory()
        os.environ["CITY_OPS_LTM_DIR"] = self._dir.name
        audit_memory._CLIENT = None
        audit_memory._COLLECTION = None

    def tearDown(self):
        audit_memory._CLIENT = None
        audit_memory._COLLECTION = None
        self._dir.cleanup()

    def test_recall_finds_same_camera_decision(self):
        audit_memory.remember({
            "action_id": "act-past",
            "camera_id": "JamCams_1",
            "kind": "infrastructure-fault",
            "decision": "APPROVED",
            "actor": "Duty officer",
            "outcome": "maintenance dispatched",
        })
        hit = audit_memory.recall(
            "JamCams_1", "infrastructure-fault", "Dispatch maintenance."
        )
        self.assertIsNotNone(hit)
        self.assertEqual(hit["action_id"], "act-past")
        self.assertIn("APPROVED", hit["note"])

    def test_persist_opens_on_empty_dir(self):
        self.assertTrue(audit_memory.persist_opens(self._dir.name))

    def test_trim_keeps_collection_card_sized(self):
        previous = audit_memory.MAX_NOTES
        audit_memory.MAX_NOTES = 2
        try:
            for idx in range(4):
                audit_memory.remember({
                    "action_id": f"act-{idx}",
                    "camera_id": "JamCams_1",
                    "kind": "camera-stale",
                    "decision": "APPROVED",
                    "outcome": f"note {idx}",
                })
            col = audit_memory._collection()
            self.assertLessEqual(col.count(), 2)
        finally:
            audit_memory.MAX_NOTES = previous


if __name__ == "__main__":
    unittest.main()
