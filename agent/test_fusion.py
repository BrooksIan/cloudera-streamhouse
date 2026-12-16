"""Unit tests for cross-domain fusion correlation (framework-free)."""

import unittest

import fusion


def d(id, lat, lon, active=True, category="Roadworks", severity="Serious"):
    return {
        "disruption_id": id,
        "lat": lat,
        "lon": lon,
        "active": active,
        "category": category,
        "severity": severity,
        "road": "[A205] TEST ROAD",
    }


CAMERA = (51.4460, -0.1070)  # Tulse Hill-ish


class HaversineTest(unittest.TestCase):
    def test_zero_distance(self):
        self.assertEqual(fusion.haversine_m(51.5, -0.1, 51.5, -0.1), 0.0)

    def test_known_distance(self):
        # Trafalgar Square to Waterloo station is roughly 1.1 km.
        metres = fusion.haversine_m(51.5080, -0.1281, 51.5033, -0.1276)
        self.assertAlmostEqual(metres, 530, delta=30)


class NearbyDisruptionsTest(unittest.TestCase):
    def test_inside_radius_matches_nearest_first(self):
        hits = fusion.nearby_disruptions(
            *CAMERA,
            [d("far", 51.4520, -0.1070), d("near", 51.4465, -0.1070)],
        )
        self.assertEqual([h["disruption_id"] for h in hits], ["near", "far"])
        self.assertEqual(hits[0]["distance_m"], round(fusion.haversine_m(*CAMERA, 51.4465, -0.1070)))

    def test_inactive_and_unlocated_never_match(self):
        hits = fusion.nearby_disruptions(
            *CAMERA,
            [d("off", CAMERA[0], CAMERA[1], active=False), d("nogeom", None, None)],
        )
        self.assertEqual(hits, [])

    def test_camera_without_coordinates_correlates_with_nothing(self):
        self.assertEqual(fusion.nearby_disruptions(None, None, [d("x", 51.5, -0.1)]), [])


class AdverseWeatherTest(unittest.TestCase):
    def test_thresholds(self):
        self.assertEqual(fusion.adverse_weather({"precipitation_mm": 1.5, "wind_kph": 10}), "heavy rain")
        self.assertEqual(fusion.adverse_weather({"precipitation_mm": 0.2, "wind_kph": 55}), "strong wind")
        self.assertIsNone(fusion.adverse_weather({"precipitation_mm": 0.2, "wind_kph": 10}))
        self.assertIsNone(fusion.adverse_weather(None))


class CorrelateTest(unittest.TestCase):
    def setUp(self):
        self.ev = {"available": False, "staleness_ms": None, "freshness_sla_ms": 600000}

    def test_nearby_disruption_upgrades_to_fault(self):
        disruptions = [d("TIMS-1", CAMERA[0], CAMERA[1])]
        kind, ev, rec = fusion.correlate(
            "camera-dead", self.ev, *CAMERA, disruptions,
            {"temperature_c": 4, "precipitation_mm": 2.0, "wind_kph": 10},
            {"forecast_band": "Low"},
        )
        self.assertEqual(kind, fusion.KIND_FAULT)
        self.assertEqual(ev["correlation"]["disruptions"][0]["disruption_id"], "TIMS-1")
        self.assertEqual(ev["correlation"]["weather"], "heavy rain")
        self.assertEqual(ev["correlation"]["air_band"], "Low")
        self.assertIn("TIMS-1", rec)
        self.assertIn("ONE correlated ticket", rec)

    def test_no_disruption_keeps_kind_and_original_recommendation(self):
        kind, ev, rec = fusion.correlate(
            "camera-dead", self.ev, *CAMERA, [d("far", 51.60, -0.10)], None, None
        )
        self.assertEqual(kind, "camera-dead")
        self.assertNotIn("correlation", ev)
        self.assertIsNone(rec)

    def test_adverse_weather_alone_enriches_but_does_not_upgrade(self):
        kind, ev, rec = fusion.correlate(
            "camera-stale", self.ev, *CAMERA, [],
            {"precipitation_mm": 0, "wind_kph": 50}, {"forecast_band": "Moderate"},
        )
        self.assertEqual(kind, "camera-stale")
        self.assertEqual(ev["correlation"]["weather"], "strong wind")
        self.assertIsNone(rec)

    def test_camera_without_location_stays_plain(self):
        kind, ev, rec = fusion.correlate(
            "camera-dead", self.ev, None, None, [d("TIMS-2", 51.5, -0.1)], None, None
        )
        self.assertEqual(kind, "camera-dead")
        self.assertIsNone(rec)


class LoadDisruptionsTest(unittest.TestCase):
    def test_skips_bad_payloads(self):
        import json
        good = json.dumps(d("TIMS-3", 51.5, -0.1))
        parsed = fusion.load_disruptions([good, "not json", None])
        self.assertEqual(len(parsed), 1)
        self.assertEqual(parsed[0]["disruption_id"], "TIMS-3")


if __name__ == "__main__":
    unittest.main()
