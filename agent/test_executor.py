import unittest

import executor


def control(decision="APPROVED", **over):
    base = {
        "decision": decision, "action_id": "act-1", "camera_id": "cam-1",
        "common_name": "A406", "kind": "camera-dead", "evidence": "{}",
        "recommendation": "dispatch", "actor": "ian", "ts": "2026-12-16T20:00:00Z",
    }
    base.update(over)
    return base


class ApplyDecision(unittest.TestCase):
    def test_approved_executes(self):
        record = executor.apply_decision(control())
        self.assertEqual(record["status"], "EXECUTED")
        self.assertEqual(record["action_id"], "act-1")
        self.assertIn("outcome", record)

    def test_approved_corridor_blocked_records_reroute_outcome(self):
        record = executor.apply_decision(control(
            kind="corridor-blocked", camera_id="A222",
            evidence='{"appliance_id":"A222","incident_id":"INC-1",'
                     '"disruption_id":"TIMS-1","disruption_lat":51.507,'
                     '"disruption_lon":-0.122}',
        ))
        self.assertEqual(record["status"], "EXECUTED")
        self.assertIn("OSRM reroute", record["outcome"])
        command = executor.reroute_command(record)
        self.assertEqual(command["appliance_id"], "A222")
        self.assertEqual(command["avoid_lat"], 51.507)
        self.assertEqual(command["action_id"], "act-1")

    def test_rejected_corridor_blocked_does_not_reroute(self):
        record = executor.apply_decision(control(
            "REJECTED", kind="corridor-blocked", camera_id="A222",
            evidence='{"appliance_id":"A222","disruption_lat":51.507,"disruption_lon":-0.122}',
        ))
        self.assertEqual(record["status"], "REJECTED")
        self.assertIsNone(executor.reroute_command(record))
        audit = executor.audit_record(record)
        self.assertEqual(audit["decision"], "REJECTED")
        self.assertEqual(audit["actor"], "ian")

    def test_degraded_corridor_does_not_reroute(self):
        record = executor.apply_decision(control(kind="corridor-degraded"))
        self.assertIsNone(executor.reroute_command(record))

    def test_vision_corridor_off_skips_reroute(self):
        import os
        previous = os.environ.get("VISION_CORRIDOR")
        os.environ["VISION_CORRIDOR"] = "0"
        try:
            record = executor.apply_decision(control(
                kind="corridor-blocked", camera_id="A222",
                evidence='{"appliance_id":"A222","disruption_lat":51.5,"disruption_lon":-0.12}',
            ))
            self.assertIsNone(executor.reroute_command(record))
        finally:
            if previous is None:
                os.environ.pop("VISION_CORRIDOR", None)
            else:
                os.environ["VISION_CORRIDOR"] = previous

    def test_rejected_rejects(self):
        record = executor.apply_decision(control("REJECTED"))
        self.assertEqual(record["status"], "REJECTED")
        self.assertNotIn("outcome", record)

    def test_no_action_without_gate_event(self):
        self.assertIsNone(executor.apply_decision(control("MAYBE")))
        self.assertIsNone(executor.apply_decision({"decision": "APPROVED"}))
        self.assertIsNone(executor.apply_decision({}))

    def test_decision_case_insensitive(self):
        record = executor.apply_decision(control("approved"))
        self.assertEqual(record["status"], "EXECUTED")


class Audit(unittest.TestCase):
    def test_executed_has_audit(self):
        record = executor.apply_decision(control())
        audit = executor.audit_record(record)
        self.assertEqual(audit["decision"], "APPROVED")
        self.assertEqual(audit["actor"], "ian")

    def test_rejected_has_audit(self):
        record = executor.apply_decision(control("REJECTED"))
        audit = executor.audit_record(record)
        self.assertEqual(audit["decision"], "REJECTED")

    def test_pending_never_audits(self):
        self.assertIsNone(executor.audit_record({"status": "PENDING_APPROVAL"}))

    def test_bad_evidence_json_falls_back(self):
        self.assertEqual(executor.parse_action("not json"), {})


if __name__ == "__main__":
    unittest.main()
