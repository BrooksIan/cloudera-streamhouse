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
