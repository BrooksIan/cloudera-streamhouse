import unittest
from datetime import datetime, timezone

import detector

NOW = 1_800_000_000_000  # ms
SLA = 600_000


def ts(iso):
    return detector.parse_ts(iso)


class ParseTs(unittest.TestCase):
    def test_flink_json_format(self):
        d = ts("2026-12-16 20:37:09.963Z")
        self.assertEqual(d.year, 2026)
        self.assertEqual(d.utcoffset().total_seconds(), 0)

    def test_iso_format(self):
        self.assertIsNotNone(ts("2026-12-16T20:37:09.963Z"))

    def test_garbage(self):
        self.assertIsNone(ts("not a time"))
        self.assertIsNone(ts(None))
        self.assertIsNone(ts(""))


class Staleness(unittest.TestCase):
    def test_positive_delta(self):
        ms = detector.staleness_ms("2026-12-16 20:00:00.000Z", "2026-12-16 20:05:00.000Z")
        self.assertEqual(ms, 300_000)

    def test_missing_capture(self):
        self.assertIsNone(detector.staleness_ms(None, "2026-12-16 20:05:00.000Z"))


class Classify(unittest.TestCase):
    def test_dead_when_unavailable(self):
        self.assertEqual(detector.classify(False, 0, SLA), detector.KIND_DEAD)

    def test_ok_within_sla(self):
        self.assertEqual(detector.classify(True, 300_000, SLA), detector.KIND_OK)

    def test_stale_over_sla(self):
        self.assertEqual(detector.classify(True, 700_000, SLA), detector.KIND_STALE)

    def test_stale_when_unparseable(self):
        self.assertEqual(detector.classify(True, None, SLA), detector.KIND_STALE)


class Throttle(unittest.TestCase):
    def test_first_breach_emits(self):
        self.assertTrue(detector.should_emit(None, detector.KIND_DEAD, NOW, 1_800_000))

    def test_ok_never_emits(self):
        self.assertFalse(detector.should_emit(None, detector.KIND_OK, NOW, 1_800_000))

    def test_same_kind_within_window_is_suppressed(self):
        prev = {"kind": detector.KIND_DEAD, "emit_ms": NOW - 60_000}
        self.assertFalse(detector.should_emit(prev, detector.KIND_DEAD, NOW, 1_800_000))

    def test_same_kind_after_window_re_emits(self):
        prev = {"kind": detector.KIND_DEAD, "emit_ms": NOW - 1_900_000}
        self.assertTrue(detector.should_emit(prev, detector.KIND_DEAD, NOW, 1_800_000))

    def test_kind_change_emits_immediately(self):
        prev = {"kind": detector.KIND_STALE, "emit_ms": NOW - 10_000}
        self.assertTrue(detector.should_emit(prev, detector.KIND_DEAD, NOW, 1_800_000))

    def test_next_state_keeps_emit_time_on_ok(self):
        prev = {"kind": detector.KIND_DEAD, "emit_ms": 123}
        state = detector.next_state(detector.KIND_OK, NOW, prev)
        self.assertEqual(state["emit_ms"], 123)


class ActionShape(unittest.TestCase):
    def test_action_record(self):
        ev = detector.evidence(False, "2026-12-16 20:00:00.000Z",
                               "2026-12-16 20:05:00.000Z", 300_000, SLA)
        action = detector.make_action("cam-1", "A406", detector.KIND_DEAD, ev,
                                      "2026-12-16T20:05:00.100Z", "act-1", "dispatch")
        self.assertEqual(action["status"], "PENDING_APPROVAL")
        self.assertIn("available", action["evidence"])

    def test_recommendations_differ_by_kind(self):
        ev = detector.evidence(True, None, None, 900_000, SLA)
        self.assertNotEqual(
            detector.recommendation_for(detector.KIND_DEAD, ev),
            detector.recommendation_for(detector.KIND_STALE, ev))


if __name__ == "__main__":
    unittest.main()


# --- Emergency response: corridor verification -------------------------------

def test_haversine_sane():
    # Trafalgar Square to Bank: roughly 2.5-3 km straight line.
    d = detector.haversine_m(51.5080, -0.1281, 51.5133, -0.0890)
    assert 2_000 < d < 4_000
    assert detector.haversine_m(None, None, 51.5, -0.1) is None


def _disruption(disruption_id="D1", lat=51.5100, lon=-0.1300, closures=True, active=True):
    return {"disruption_id": disruption_id, "road": "Oxford St", "category": "Works",
            "lat": lat, "lon": lon, "has_closures": closures, "active": active}


def test_corridor_verdict_blocked():
    appliance = {"lat": 51.5095, "lon": -0.1330}
    kind, d = detector.corridor_verdict(appliance, [_disruption()])
    assert kind == detector.KIND_CORRIDOR_BLOCKED
    assert d["disruption_id"] == "D1"


def test_corridor_verdict_degraded():
    appliance = {"lat": 51.5095, "lon": -0.1330}
    kind, _ = detector.corridor_verdict(appliance, [_disruption(closures=False)])
    assert kind == detector.KIND_CORRIDOR_DEGRADED


def test_corridor_verdict_clear_and_radius():
    appliance = {"lat": 51.5095, "lon": -0.1330}
    # > 350 m away -> clear.
    far = _disruption(lat=51.5160, lon=-0.1420)
    assert detector.corridor_verdict(appliance, [far]) == (detector.KIND_OK, None)
    assert detector.corridor_verdict({"lat": None, "lon": None}, [_disruption()]) == (detector.KIND_OK, None)


def test_emergency_emit_throttle():
    now = 1_000_000.0
    assert detector.emergency_should_emit(None, "corridor-blocked", "I1", "D1", now, 60_000)
    prev = detector.emergency_next_state("corridor-blocked", "I1", "D1", now)
    assert not detector.emergency_should_emit(prev, "corridor-blocked", "I1", "D1", now + 10_000, 60_000)
    # New disruption on the same incident emits again.
    assert detector.emergency_should_emit(prev, "corridor-blocked", "I1", "D2", now + 10_000, 60_000)
    # Re-emit after the interval.
    assert detector.emergency_should_emit(prev, "corridor-blocked", "I1", "D1", now + 61_000, 60_000)
    # Arrival keyed per incident.
    assert detector.emergency_should_emit(prev, "arrival-confirmed", "I1", None, now, 60_000)


def test_corridor_recommendation_cites_vision_and_blind():
    blocked = detector.emergency_recommendation("corridor-blocked", {
        "disruption_road": "A201",
        "disruption_category": "Works",
        "blockage_distance_m": 80,
        "vision": {
            "label": "queued",
            "camera_id": "JamCams_1",
            "capture_age_ms": 120000,
            "caption": "stub caption",
        },
    })
    assert "JamCam JamCams_1 is queued" in blocked
    blind = detector.emergency_recommendation("corridor-degraded", {
        "disruption_road": "A201",
        "blockage_distance_m": 80,
        "vision": {"visually_blind": True, "label": "unreadable"},
    })
    assert "visually blind" in blind
