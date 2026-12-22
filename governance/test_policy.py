import unittest

import policy


class Policy(unittest.TestCase):
    def test_camera_read_is_current_state(self):
        stamp = policy.evaluate("city_camera_state", "read")
        self.assertTrue(stamp["allow"])
        self.assertEqual(stamp["policy_id"], "city-current-read")
        self.assertIn("atlas:fluss-current", stamp["tags"])

    def test_replay_is_history(self):
        stamp = policy.evaluate("replay-freshness", "read")
        self.assertEqual(stamp["policy_id"], "city-history-read")
        self.assertIn("atlas:iceberg-history", stamp["tags"])

    def test_camera_history_is_history(self):
        stamp = policy.evaluate("city_camera_history", "read")
        self.assertTrue(stamp["allow"])
        self.assertEqual(stamp["policy_id"], "city-history-read")

    def test_decide_is_the_only_write(self):
        stamp = policy.evaluate("agent_decide", "write")
        self.assertTrue(stamp["allow"])
        self.assertEqual(stamp["policy_id"], "hitl-decision")
        self.assertIn("ranger:hitl-required", stamp["tags"])

    def test_unknown_tool_is_default_deny(self):
        stamp = policy.evaluate("drop_table", "read")
        self.assertFalse(stamp["allow"])
        self.assertEqual(stamp["policy_id"], "deny-default")

    def test_write_to_a_read_tool_does_not_match_the_read_allow(self):
        stamp = policy.evaluate("city_camera_state", "write")
        self.assertFalse(stamp["allow"])
        self.assertEqual(stamp["policy_id"], "deny-default")


if __name__ == "__main__":
    unittest.main()
