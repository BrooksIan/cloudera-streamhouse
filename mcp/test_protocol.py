import json
import unittest
from unittest import mock

import protocol


class Protocol(unittest.TestCase):
    def test_initialize_lists_tools_capability(self):
        reply = protocol.handle_rpc({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "t", "version": "0"}},
        })
        assert reply is not None
        self.assertEqual(reply["result"]["protocolVersion"], "2024-11-05")
        self.assertIn("tools", reply["result"]["capabilities"])
        self.assertIn("prompts", reply["result"]["capabilities"])
        self.assertEqual(reply["result"]["serverInfo"]["name"], "streamhouse-city")

    def test_initialized_notification_has_no_reply(self):
        reply = protocol.handle_rpc({
            "jsonrpc": "2.0",
            "method": "notifications/initialized",
        })
        self.assertIsNone(reply)

    def test_tools_list(self):
        reply = protocol.handle_rpc({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
        assert reply is not None
        names = [tool["name"] for tool in reply["result"]["tools"]]
        self.assertIn("city_camera_state", names)
        self.assertIn("agent_decide", names)

    def test_tools_call_wraps_json_text(self):
        with mock.patch("protocol.call_tool", return_value={"ok": True, "camera_id": "JamCams_1", "freshness": "stale"}):
            reply = protocol.handle_rpc({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {"name": "city_camera_state", "arguments": {"camera_id": "JamCams_1"}},
            })
        assert reply is not None
        text = reply["result"]["content"][0]["text"]
        payload = json.loads(text)
        self.assertEqual(payload["freshness"], "stale")
        self.assertFalse(reply["result"]["isError"])

    def test_parse_error(self):
        reply = protocol.handle_body("{")
        assert isinstance(reply, dict)
        self.assertEqual(reply["error"]["code"], -32700)

    def test_read_path_hides_decide(self):
        listed = protocol.handle_rpc(
            {"jsonrpc": "2.0", "id": 4, "method": "tools/list"},
            read_only=True,
        )
        assert listed is not None
        names = [tool["name"] for tool in listed["result"]["tools"]]
        self.assertEqual(names, [
            "city_camera_state",
            "city_camera_history",
            "city_road_watch",
            "city_fleet_freshness",
            "city_corridor_history",
            "agent_pending_actions",
            "agent_audit_tail",
        ])
        self.assertNotIn("agent_decide", names)
        denied = protocol.handle_rpc({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {"name": "agent_decide", "arguments": {"action_id": "act-1", "approve": True}},
        }, read_only=True)
        assert denied is not None
        payload = json.loads(denied["result"]["content"][0]["text"])
        self.assertFalse(payload["ok"])
        self.assertIn("read-only", payload["error"])

    def test_prompts_list_duty_questions(self):
        reply = protocol.handle_rpc({"jsonrpc": "2.0", "id": 6, "method": "prompts/list"})
        assert reply is not None
        prompts = {row["name"]: row for row in reply["result"]["prompts"]}
        self.assertEqual(prompts["fleet-sla-breaches"]["tool"], "city_fleet_freshness")
        self.assertEqual(prompts["empty-docks-disrupted-lines"]["tool"], "city_mobility_watch")
        self.assertEqual(prompts["pending-approvals"]["tool"], "agent_pending_actions")
        self.assertEqual(prompts["corridor-14-05"]["tool"], "city_corridor_history")
        self.assertEqual(prompts["corridor-14-05"]["toolArguments"], {"as_of": "14:05"})
        self.assertIn("Which cameras breach the freshness SLA right now?", prompts["fleet-sla-breaches"]["description"])

    def test_prompts_get_corridor(self):
        reply = protocol.handle_rpc({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "prompts/get",
            "params": {"name": "corridor-14-05"},
        })
        assert reply is not None
        self.assertEqual(reply["result"]["tool"], "city_corridor_history")
        self.assertEqual(reply["result"]["toolArguments"], {"as_of": "14:05"})
        text = reply["result"]["messages"][0]["content"]["text"]
        self.assertIn("city_corridor_history", text)
        self.assertIn("14:05", text)

    def test_tools_call_unchanged_after_prompts(self):
        with mock.patch("protocol.call_tool", return_value={"ok": True, "count": 2}):
            reply = protocol.handle_rpc({
                "jsonrpc": "2.0",
                "id": 8,
                "method": "tools/call",
                "params": {"name": "agent_pending_actions", "arguments": {}},
            })
        assert reply is not None
        payload = json.loads(reply["result"]["content"][0]["text"])
        self.assertEqual(payload["count"], 2)
        self.assertFalse(reply["result"]["isError"])


if __name__ == "__main__":
    unittest.main()
