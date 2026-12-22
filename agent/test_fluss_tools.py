import json
import unittest
from unittest import mock

import fluss_tools
import mcp_tools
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

    def test_disruption_lookup_returns_json_from_sidecar(self):
        payload = {"disruption_id": "TIMS-1", "active": True}
        fake = mock.Mock()
        fake.read.return_value = json.dumps(payload).encode()
        fake.__enter__ = mock.Mock(return_value=fake)
        fake.__exit__ = mock.Mock(return_value=False)
        with mock.patch("fluss_tools.urllib.request.urlopen", return_value=fake):
            result = json.loads(fluss_tools.lookup_disruption("TIMS-1"))
        self.assertEqual(result["disruption_id"], "TIMS-1")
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
                {
                    "role": "assistant",
                    "tool_calls": [{
                        "function": {"name": "lookup_camera", "arguments": "{}"},
                    }],
                },
                {"role": "tool", "content": "{\"camera_id\":\"JamCams_1\",\"available\":false}"},
            ],
            "tools": [{"type": "function", "function": {"name": "lookup_camera"}}],
        }
        plan = openai_stub.plan(body)
        content = json.loads(plan["choices"][0]["message"]["content"])
        self.assertIn("HITL", content["recommendation"])
        self.assertIn("JamCams_1", content["lookup"])
        self.assertEqual(content["tools"], ["lookup_camera"])

    def test_calls_disruption_then_weather_when_registered(self):
        tools = [
            {"type": "function", "function": {"name": "lookup_camera"}},
            {"type": "function", "function": {"name": "lookup_disruption"}},
            {"type": "function", "function": {"name": "lookup_weather"}},
        ]
        after_camera = {
            "messages": [
                {
                    "role": "user",
                    "content": "camera_id: JamCams_1\ndisruption_id: TIMS-9",
                },
                {
                    "role": "assistant",
                    "tool_calls": [{"function": {"name": "lookup_camera"}}],
                },
                {"role": "tool", "content": "{\"camera_id\":\"JamCams_1\"}"},
            ],
            "tools": tools,
        }
        plan = openai_stub.plan(after_camera)
        message = plan["choices"][0]["message"]
        self.assertEqual(plan["choices"][0]["finish_reason"], "tool_calls")
        self.assertEqual(message["tool_calls"][0]["function"]["name"], "lookup_disruption")
        args = json.loads(message["tool_calls"][0]["function"]["arguments"])
        self.assertEqual(args["disruption_id"], "TIMS-9")

        after_disruption = {
            "messages": after_camera["messages"] + [
                {
                    "role": "assistant",
                    "tool_calls": [{"function": {"name": "lookup_disruption"}}],
                },
                {"role": "tool", "content": "{\"disruption_id\":\"TIMS-9\"}"},
            ],
            "tools": tools,
        }
        weather = openai_stub.plan(after_disruption)
        self.assertEqual(
            weather["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
            "lookup_weather",
        )

    def test_echoes_action_id_from_prompt(self):
        body = {
            "messages": [
                {"role": "user", "content": "action_id: act-abc123\ncamera_id: JamCams_1"},
                {
                    "role": "assistant",
                    "tool_calls": [{"function": {"name": "lookup_camera"}}],
                },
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
        self.assertEqual(
            evidence["react"]["tools"],
            ["lookup_camera", "lookup_disruption", "lookup_weather"],
        )
        self.assertEqual(merged["recommendation"], "Hold at the gate.")
        self.assertEqual(merged["status"], "PENDING_APPROVAL")

    def test_action_from_row_extracts_disruption_id(self):
        row = (
            "act-1", "JamCams_1", "A10", "infrastructure-fault",
            json.dumps({
                "correlation": {"disruptions": [{"disruption_id": "TIMS-9"}]},
            }),
            "Hold.", "PENDING_APPROVAL", "2026-12-22T00:00:00Z",
        )
        action = react_enrich.action_from_row(row)
        self.assertEqual(action["camera_id"], "JamCams_1")
        self.assertEqual(action["disruption_id"], "TIMS-9")


class McpToolkitTest(unittest.TestCase):
    def test_read_allowlist_excludes_writes(self):
        self.assertNotIn("agent_decide", mcp_tools.MCP_READ_TOOLS)
        self.assertNotIn("city_camera_replay", mcp_tools.MCP_READ_TOOLS)
        self.assertFalse(mcp_tools.allowed_mcp_tool("agent_decide"))
        self.assertTrue(mcp_tools.allowed_mcp_tool("city_camera_state"))
        self.assertEqual(
            react_enrich.CAMERA_REACT_ALL_TOOLS[:3],
            ["lookup_camera", "lookup_disruption", "lookup_weather"],
        )
        self.assertIn("city_camera_state", react_enrich.CAMERA_REACT_ALL_TOOLS)
        self.assertNotIn("agent_decide", react_enrich.CAMERA_REACT_ALL_TOOLS)

    def test_filter_keeps_only_read_tools(self):
        tools = [
            mock.Mock(metadata=mock.Mock(name="city_camera_state")),
            mock.Mock(metadata=mock.Mock(name="agent_decide")),
            mock.Mock(metadata=mock.Mock(name="city_camera_replay")),
            mock.Mock(metadata=mock.Mock(name="agent_audit_tail")),
        ]
        # mock.Mock(name=...) sets the mock's own name, not metadata.name.
        tools[0].metadata.name = "city_camera_state"
        tools[1].metadata.name = "agent_decide"
        tools[2].metadata.name = "city_camera_replay"
        tools[3].metadata.name = "agent_audit_tail"
        kept = [tool.metadata.name for tool in mcp_tools.filter_mcp_tools(tools)]
        self.assertEqual(kept, ["city_camera_state", "agent_audit_tail"])

    def test_stub_calls_mcp_camera_state_after_fluss_lookups(self):
        tools = [
            {"type": "function", "function": {"name": name}}
            for name in react_enrich.CAMERA_REACT_ALL_TOOLS + ["agent_decide"]
        ]
        body = {
            "messages": [
                {"role": "user", "content": "camera_id: JamCams_1"},
                {"role": "assistant", "tool_calls": [{"function": {"name": "lookup_camera"}}]},
                {"role": "tool", "content": "{\"camera_id\":\"JamCams_1\"}"},
                {"role": "assistant", "tool_calls": [{"function": {"name": "lookup_weather"}}]},
                {"role": "tool", "content": "{\"location\":\"london\"}"},
            ],
            "tools": tools,
        }
        plan = openai_stub.plan(body)
        message = plan["choices"][0]["message"]
        self.assertEqual(plan["choices"][0]["finish_reason"], "tool_calls")
        self.assertEqual(message["tool_calls"][0]["function"]["name"], "city_camera_state")
        args = json.loads(message["tool_calls"][0]["function"]["arguments"])
        self.assertEqual(args["camera_id"], "JamCams_1")

    def test_stub_never_selects_agent_decide(self):
        body = {
            "messages": [{"role": "user", "content": "camera_id: JamCams_1"}],
            "tools": [{"type": "function", "function": {"name": "agent_decide"}}],
        }
        plan = openai_stub.plan(body)
        self.assertEqual(plan["choices"][0]["finish_reason"], "stop")
        self.assertIsNone(plan["choices"][0]["message"].get("tool_calls"))


if __name__ == "__main__":
    unittest.main()
