import json
import unittest

import city_ops
import detector

NOW = 1_800_000_000_000
SLA = 600_000
RE_EMIT = 1_800_000


def stale_obs(camera_id="JamCams_00001.00001"):
    return city_ops.observation_record(
        camera_id,
        "Test camera",
        51.5,
        -0.12,
        True,
        "NB",
        "https://example.test/cam.jpg",
        "2026-12-16 20:00:00.000Z",
        "2026-12-16 20:20:00.000Z",
    )


class MemoryThrottle(unittest.TestCase):
    def test_first_stale_emits_and_records_throttle(self):
        action, memory = city_ops.classify_camera_observation(
            stale_obs(),
            {"disruptions": [], "weather": None, "air": None},
            {},
            now_ms=NOW,
            sla_ms=SLA,
            re_emit_ms=RE_EMIT,
        )
        self.assertIsNotNone(action)
        self.assertEqual(action["kind"], detector.KIND_STALE)
        self.assertEqual(action["status"], "PENDING_APPROVAL")
        evidence = json.loads(action["evidence"])
        self.assertFalse(evidence["memory"]["seen_before"])
        self.assertEqual(memory["throttle_kind"], detector.KIND_STALE)
        self.assertEqual(memory["last_kind"], "")

    def test_second_stale_inside_window_is_throttled(self):
        _, memory = city_ops.classify_camera_observation(
            stale_obs(),
            {"disruptions": [], "weather": None, "air": None},
            {},
            now_ms=NOW,
            sla_ms=SLA,
            re_emit_ms=RE_EMIT,
        )
        action, memory = city_ops.classify_camera_observation(
            stale_obs(),
            {"disruptions": [], "weather": None, "air": None},
            memory,
            now_ms=NOW + 60_000,
            sla_ms=SLA,
            re_emit_ms=RE_EMIT,
        )
        self.assertIsNone(action)
        self.assertEqual(memory["throttle_kind"], detector.KIND_STALE)

    def test_second_breach_sees_previous_ticket(self):
        first, memory = city_ops.classify_camera_observation(
            stale_obs(),
            {"disruptions": [], "weather": None, "air": None},
            {},
            now_ms=NOW,
            sla_ms=SLA,
            re_emit_ms=RE_EMIT,
        )
        memory = city_ops.next_memory(
            memory,
            first["kind"],
            NOW,
            emitted=False,
            record_ticket=True,
            update_throttle=False,
            recommendation=first["recommendation"],
            action_id=first["action_id"],
        )
        second, memory = city_ops.classify_camera_observation(
            stale_obs(),
            {"disruptions": [], "weather": None, "air": None},
            memory,
            now_ms=NOW + RE_EMIT + 1,
            sla_ms=SLA,
            re_emit_ms=RE_EMIT,
        )
        self.assertIsNotNone(second)
        evidence = json.loads(second["evidence"])
        self.assertTrue(evidence["memory"]["seen_before"])
        self.assertEqual(evidence["memory"]["last_kind"], detector.KIND_STALE)
        self.assertEqual(evidence["memory"]["last_action_id"], first["action_id"])
        self.assertEqual(memory["last_action_id"], first["action_id"])

    def test_last_recommendation_stays_card_sized(self):
        memory = city_ops.next_memory(
            {},
            detector.KIND_STALE,
            NOW,
            emitted=False,
            record_ticket=True,
            update_throttle=False,
            recommendation=("previous_recommendation: " + ("x" * 2000)),
            action_id="act-prev",
        )
        self.assertLessEqual(len(memory["last_recommendation"]), city_ops.MAX_RECOMMENDATION)
        action, _ = city_ops.classify_camera_observation(
            stale_obs(),
            {"disruptions": [], "weather": None, "air": None},
            memory,
            now_ms=NOW + RE_EMIT + 1,
            sla_ms=SLA,
            re_emit_ms=RE_EMIT,
        )
        evidence = json.loads(action["evidence"])
        self.assertLessEqual(
            len(evidence["memory"]["last_recommendation"]),
            city_ops.MAX_RECOMMENDATION,
        )
        fields = city_ops.draft_prompt_fields(action, memory)
        self.assertLessEqual(
            len(fields["previous_recommendation"]),
            city_ops.MAX_RECOMMENDATION,
        )

    def test_domain_routing_and_corridor_asks_camera(self):
        self.assertEqual(city_ops.domain_for_kind("camera-stale"), "camera")
        self.assertEqual(city_ops.domain_for_kind("dock-rebalance"), "mobility")
        self.assertEqual(city_ops.domain_for_kind("route-advisory"), "transit")
        self.assertEqual(city_ops.domain_for_kind("corridor-blocked"), "emergency")
        self.assertTrue(city_ops.asks_camera_subagent("corridor-blocked"))
        self.assertFalse(city_ops.asks_camera_subagent("camera-stale"))

    def test_ok_clears_throttle_and_does_not_emit(self):
        _, memory = city_ops.classify_camera_observation(
            stale_obs(),
            {"disruptions": [], "weather": None, "air": None},
            {},
            now_ms=NOW,
            sla_ms=SLA,
            re_emit_ms=RE_EMIT,
        )
        fresh = city_ops.observation_record(
            "JamCams_00001.00001",
            "Test camera",
            51.5,
            -0.12,
            True,
            "NB",
            "https://example.test/cam.jpg",
            "2026-12-16 20:19:00.000Z",
            "2026-12-16 20:20:00.000Z",
        )
        action, memory = city_ops.classify_camera_observation(
            fresh,
            {"disruptions": [], "weather": None, "air": None},
            memory,
            now_ms=NOW + 1_000,
            sla_ms=SLA,
            re_emit_ms=RE_EMIT,
        )
        self.assertIsNone(action)
        self.assertEqual(memory["throttle_kind"], detector.KIND_OK)


if __name__ == "__main__":
    unittest.main()
