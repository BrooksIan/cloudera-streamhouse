import json
import unittest
from unittest import mock

import fluss_tools
import openai_stub
import react_enrich


class LookupCameraTest(unittest.TestCase):
    def test_returns_json_from_sidecar(self):
        payload = {"camera_id": "JamCams_1", "available": True}
        fake = mock.Mock()
        fake.read.return_value = json.dumps(payload).encode()
        fake.__enter__ = mock.Mock(return_value=fake)
        fake.__exit__ = mock.Mock(return_value=False)
        with mock.patch("fluss_tools.urllib.request.urlopen", return_value=fake):
            result = json.loads(fluss_tools.lookup_camera("JamCams_1"))
        self.assertEqual(result["camera_id"], "JamCams_1")
        self.assertTrue(result["ok"])

    def test_http_error_is_model_visible(self):
        error = fluss_tools.urllib.error.HTTPError(
            "http://fluss-lookup:8088/tables/cameras/missing",
            404, "missing", hdrs=None, fp=mock.Mock(read=mock.Mock(return_value=b"gone")))
        with mock.patch("fluss_tools.urllib.request.urlopen", side_effect=error):
            result = json.loads(fluss_tools.lookup_camera("missing"))
        self.assertFalse(result["ok"])
        self.assertEqual(result["status"], 404)


class StubPlannerTest(unittest.TestCase):
    def test_first_turn_requests_camera_lookup(self):
        body = {
            "model": "streamhouse-react-stub",
            "messages": [{"role": "user", "content": "camera_id: JamCams_00001.00101"}],
            "tools": [{"type": "function", "function": {"name": "lookup_camera"}}],
        }
        plan = openai_stub.plan(body)
        message = plan["choices"][0]["message"]
        self.assertEqual(plan["choices"][0]["finish_reason"], "tool_calls")
        self.assertEqual(message["tool_calls"][0]["function"]["name"], "lookup_camera")
        args = json.loads(message["tool_calls"][0]["function"]["arguments"])
        self.assertEqual(args["camera_id"], "JamCams_00001.00101")

    def test_second_turn_drafts_recommendation(self):
        body = {
            "messages": [
                {"role": "user", "content": "camera_id: JamCams_1"},
                {"role": "tool", "content": "{\"camera_id\":\"JamCams_1\",\"available\":false}"},
            ],
            "tools": [{"type": "function", "function": {"name": "lookup_camera"}}],
        }
        plan = openai_stub.plan(body)
        content = json.loads(plan["choices"][0]["message"]["content"])
        self.assertIn("HITL", content["recommendation"])
        self.assertIn("JamCams_1", content["lookup"])

    def test_echoes_action_id_from_prompt(self):
        body = {
            "messages": [
                {"role": "user", "content": "action_id: act-abc123\ncamera_id: JamCams_1"},
                {"role": "tool", "content": "{\"camera_id\":\"JamCams_1\"}"},
            ],
            "tools": [{"type": "function", "function": {"name": "lookup_camera"}}],
        }
        content = json.loads(openai_stub.plan(body)["choices"][0]["message"]["content"])
        self.assertEqual(content["action_id"], "act-abc123")


class MergeRecommendationTest(unittest.TestCase):
    def test_timeout_keeps_detector_text_without_react_stamp(self):
        action = {
            "action_id": "act-1",
            "camera_id": "JamCams_1",
            "evidence": "{\"available\": false}",
            "recommendation": "Dispatch maintenance.",
            "status": "PENDING_APPROVAL",
        }
        merged = react_enrich.merge_recommendation(action, None)
        evidence = json.loads(merged["evidence"])
        self.assertNotIn("react", evidence)
        self.assertEqual(merged["recommendation"], "Dispatch maintenance.")
        self.assertEqual(merged["status"], "PENDING_APPROVAL")

    def test_draft_stamps_fluss_tool_and_keeps_gate(self):
        action = {
            "action_id": "act-1",
            "camera_id": "JamCams_1",
            "evidence": "{\"available\": false}",
            "recommendation": "Dispatch maintenance.",
            "status": "PENDING_APPROVAL",
        }
        merged = react_enrich.merge_recommendation(
            action, {"action_id": "act-1", "recommendation": "Hold at the gate."})
        evidence = json.loads(merged["evidence"])
        self.assertEqual(evidence["react"]["tool"], "lookup_camera")
        self.assertEqual(merged["recommendation"], "Hold at the gate.")
        self.assertEqual(merged["status"], "PENDING_APPROVAL")


if __name__ == "__main__":
    unittest.main()
