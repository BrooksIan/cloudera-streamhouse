"""Unit tests for the cycle-hire dock rebalancing logic (framework-free)."""

import unittest

import detector


class ClassifyDockTest(unittest.TestCase):
    def test_extremes(self):
        self.assertEqual(detector.classify_dock(0, 15), "dock-empty")
        self.assertEqual(detector.classify_dock(15, 0), "dock-full")

    def test_middling_is_ok(self):
        self.assertEqual(detector.classify_dock(7, 8), detector.KIND_OK)

    def test_unknown_counts_are_ok(self):
        self.assertEqual(detector.classify_dock(None, 3), detector.KIND_OK)
        self.assertEqual(detector.classify_dock(3, None), detector.KIND_OK)


class DockCorrelationTest(unittest.TestCase):
    def test_disrupted_lines_correlate(self):
        c = detector.dock_correlation(
            "dock-empty",
            [{"line_id": "victoria", "line_name": "Victoria", "status": "Minor Delays"}],
            None,
        )
        self.assertEqual(c["disrupted_lines"][0]["line_id"], "victoria")

    def test_adverse_weather_correlates(self):
        c = detector.dock_correlation(
            "dock-full", [], {"precipitation_mm": 2.0, "wind_kph": 5})
        self.assertEqual(c["weather"]["precipitation_mm"], 2.0)

    def test_no_context_no_correlation(self):
        self.assertIsNone(
            detector.dock_correlation("dock-empty", [], {"precipitation_mm": 0, "wind_kph": 10}))
        self.assertIsNone(detector.dock_correlation("dock-empty", [], None))


class DockShouldEmitTest(unittest.TestCase):
    def test_emit_on_entering_extreme(self):
        self.assertTrue(detector.dock_should_emit(None, "dock-empty", False, 1000, 60_000))
        self.assertTrue(detector.dock_should_emit(
            {"dock_state": "dock-full", "emit_ms": 0}, "dock-empty", False, 1000, 60_000))

    def test_no_reemit_without_correlation(self):
        prev = {"dock_state": "dock-empty", "emit_ms": 0}
        self.assertFalse(detector.dock_should_emit(prev, "dock-empty", False, 999_999, 60_000))

    def test_reemit_with_correlation_after_interval(self):
        prev = {"dock_state": "dock-empty", "emit_ms": 0}
        self.assertFalse(detector.dock_should_emit(prev, "dock-empty", True, 30_000, 60_000))
        self.assertTrue(detector.dock_should_emit(prev, "dock-empty", True, 61_000, 60_000))

    def test_ok_never_emits_and_keeps_timestamp(self):
        self.assertFalse(detector.dock_should_emit(None, detector.KIND_OK, True, 1000, 60_000))
        state = detector.dock_next_state(detector.KIND_OK, 5000, {"dock_state": "dock-empty", "emit_ms": 1000})
        self.assertEqual(state["emit_ms"], 1000)


class DockRecommendationTest(unittest.TestCase):
    def test_empty_recommendation_mentions_rebalance(self):
        rec = detector.dock_recommendation(
            "dock-empty", {"dock_id": "BikePoints_1", "bikes": 0, "empty_docks": 15, "total_docks": 15}, None)
        self.assertIn("NO bikes", rec)
        self.assertIn("Rebalance", rec)

    def test_full_recommendation_mentions_free_docks(self):
        rec = detector.dock_recommendation(
            "dock-full", {"dock_id": "BikePoints_1", "bikes": 15, "empty_docks": 0, "total_docks": 15}, None)
        self.assertIn("FULL", rec)

    def test_correlation_adds_why_now(self):
        rec = detector.dock_recommendation(
            "dock-empty",
            {"dock_id": "BikePoints_1", "bikes": 0, "empty_docks": 15, "total_docks": 15},
            {
                "disrupted_lines": [{"line_id": "victoria", "line_name": "Victoria", "status": "Suspended"}],
                "weather": {"precipitation_mm": 1.5, "wind_kph": 10},
            },
        )
        self.assertIn("Why now", rec)
        self.assertIn("Victoria", rec)
        self.assertIn("rain", rec)


if __name__ == "__main__":
    unittest.main()
