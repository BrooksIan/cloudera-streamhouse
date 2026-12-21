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


if __name__ == "__main__":
    unittest.main()
