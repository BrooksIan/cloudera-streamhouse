"""Unit tests for the route-advisory transition logic and journey parsing."""

import json
import os
import shutil
import tempfile
import unittest
from unittest import mock

import detector
import journey
import journey_tools


class RouteTransitionTest(unittest.TestCase):
    def test_emits_on_ok_to_disrupted(self):
        self.assertTrue(detector.route_should_emit({"disrupted": False}, True, 1000.0, 60_000.0))

    def test_emits_on_first_sighting(self):
        # Initial state is None: a line already disrupted at job start still
        # counts as a transition, otherwise an ongoing incident never advises.
        self.assertTrue(detector.route_should_emit(None, True, 1000.0, 60_000.0))

    def test_no_emit_while_disrupted(self):
        self.assertFalse(detector.route_should_emit({"disrupted": True}, True, 1000.0, 60_000.0))

    def test_no_emit_on_recovery(self):
        self.assertFalse(detector.route_should_emit({"disrupted": True}, False, 1000.0, 60_000.0))

    def test_cooldown_suppresses_flap_re_emit(self):
        # A line that flaps disrupted/ok and back within the cooldown window
        # (or a history replay at job startup) must not re-advise.
        prev = {"disrupted": False, "last_emit_ms": 500_000.0}
        self.assertFalse(detector.route_should_emit(prev, True, 504_000.0, 60_000.0))
        self.assertTrue(detector.route_should_emit(prev, True, 570_000.0, 60_000.0))

    def test_next_state_carries_last_emit(self):
        self.assertEqual(detector.route_next_state(True), {"disrupted": True})
        self.assertEqual(
            detector.route_next_state(False, 123.0),
            {"disrupted": False, "last_emit_ms": 123.0})


class ParseLegsTest(unittest.TestCase):
    def test_parses_leg_fields(self):
        raw = {
            "legs": [
                {"mode": {"name": "tube"}, "line": {"name": "Victoria"},
                 "duration": 8.0, "instruction": {"summary": "Victoria to Bank"}},
                {"mode": {"name": "walking"}, "line": None,
                 "duration": 2.0, "instruction": {"summary": "Walk to Bank"}},
            ]
        }
        legs = journey._parse_legs(raw)
        self.assertEqual(legs[0]["mode"], "tube")
        self.assertEqual(legs[0]["line"], "Victoria")
        self.assertEqual(legs[0]["duration_min"], 8)
        self.assertEqual(legs[1]["duration_min"], 2)

    def test_line_falls_back_to_route_options(self):
        # Tube legs carry the line in routeOptions, not line.name.
        legs = journey._parse_legs({"legs": [{
            "mode": {"name": "tube"}, "line": {"name": None},
            "duration": 7, "routeOptions": [{"name": "Northern"}],
            "instruction": {"summary": "Northern line to London Bridge"},
        }]})
        self.assertEqual(legs[0]["line"], "Northern")

    def test_durations_are_minutes_not_seconds(self):
        legs = journey._parse_legs({"legs": [{
            "mode": {"name": "tube"}, "duration": 7,
            "instruction": {"summary": "s"},
        }]})
        self.assertEqual(legs[0]["duration_min"], 7)

    def test_empty_journey_gives_no_legs(self):
        self.assertEqual(journey._parse_legs({}), [])

    def test_missing_fields_tolerated(self):
        legs = journey._parse_legs({"legs": [{"duration": 1}]})
        self.assertEqual(legs[0]["mode"], "")
        self.assertEqual(legs[0]["line"], "")
        self.assertEqual(legs[0]["duration_min"], 1)


class HubStationsTest(unittest.TestCase):
    def test_filters_to_curated_hubs_with_coordinates(self):
        stops = [
            {"id": "940GZZLUKSX", "lat": 51.5308, "lon": -0.1238},
            {"id": "940GZZLUBND"},
            {"id": "940GZZLULNB", "lat": 51.5045, "lon": -0.0865},
        ]
        with mock.patch.object(journey, "_get_json", return_value=stops):
            hubs = journey.hub_stations_on_line("northern")
        self.assertEqual(hubs, [("940GZZLUKSX", "King's Cross St Pancras", 51.5308, -0.1238),
                                ("940GZZLULNB", "London Bridge", 51.5045, -0.0865)])

    def test_bad_response_gives_no_hubs(self):
        with mock.patch.object(journey, "_get_json", return_value=None):
            self.assertEqual(journey.hub_stations_on_line("x"), [])


class RouteAdvisoryTest(unittest.TestCase):
    def test_happy_path_builds_evidence_and_recommendation(self):
        planner = {
            "journeys": [{
                "duration": 15.0,
                "legs": [
                    {"mode": {"name": "tube"}, "line": {"name": "Northern"},
                     "duration": 13.0, "instruction": {"summary": "KSX to LNB"}},
                ],
            }]
        }
        with mock.patch.object(
            journey, "hub_stations_on_line",
            return_value=[("940GZZLUKSX", "King's Cross St Pancras", 51.5308, -0.1238),
                          ("940GZZLULNB", "London Bridge", 51.5045, -0.0865)],
        ), mock.patch.object(journey, "_get_json", return_value=planner):
            result = journey.route_advisory_for_line(
                "northern", "Northern", "Severe Delays", "signal failure")
        self.assertIsNotNone(result)
        evidence, recommendation = result
        self.assertEqual(evidence["from"], "King's Cross St Pancras")
        self.assertEqual(evidence["to"], "London Bridge")
        self.assertEqual(evidence["lat"], 51.5308)
        self.assertEqual(evidence["lon"], -0.1238)
        self.assertEqual(evidence["duration_min"], 15)
        self.assertEqual(evidence["legs"][0]["line"], "Northern")
        self.assertIn("Northern", recommendation)
        self.assertIn("15 min", recommendation)

    def test_no_planner_data_is_none(self):
        with mock.patch.object(
            journey, "hub_stations_on_line",
            return_value=[("940GZZLUKSX", "King's Cross St Pancras", 51.5308, -0.1238),
                          ("940GZZLULNB", "London Bridge", 51.5045, -0.0865)],
        ), mock.patch.object(journey, "_get_json", return_value=None):
            self.assertIsNone(
                journey.route_advisory_for_line("n", "Northern", "Severe", ""))

    def test_fewer_than_two_hubs_is_none(self):
        with mock.patch.object(
            journey, "hub_stations_on_line",
            return_value=[("940GZZLUKSX", "King's Cross St Pancras", 51.5308, -0.1238)],
        ):
            self.assertIsNone(
                journey.route_advisory_for_line("n", "Northern", "Severe", ""))


class JourneyToolTest(unittest.TestCase):
    def setUp(self):
        self.cache = tempfile.mkdtemp(prefix="journey-cache-")
        self.addCleanup(shutil.rmtree, self.cache, True)
        self.env = mock.patch.dict(
            os.environ, {"JOURNEY_TOOL_CACHE_DIR": self.cache})
        self.env.start()
        self.addCleanup(self.env.stop)
        journey_tools.CACHE_DIR = self.cache

    def test_first_call_hits_planner_and_records_advisory(self):
        advisory = (
            {
                "line": "bakerloo",
                "line_name": "Bakerloo",
                "from": "Oxford Circus",
                "to": "Waterloo",
                "duration_min": 12,
                "planner": "TfL Journey Planner (disruption-aware)",
            },
            "Bakerloo is in Severe Delays. Fastest live alternative.",
        )
        with mock.patch.object(
            journey, "route_advisory_for_line", return_value=advisory,
        ) as planner:
            first = json.loads(journey_tools.lookup_journey(
                "bakerloo", "route-abc123", "Bakerloo", "Severe Delays", "signal"))
            second = json.loads(journey_tools.lookup_journey(
                "bakerloo", "route-abc123", "Bakerloo", "Severe Delays", "signal"))
        self.assertTrue(first["ok"])
        self.assertEqual(first["source"], "tfl")
        self.assertEqual(first["from"], "Oxford Circus")
        self.assertEqual(second["source"], "recorded")
        self.assertEqual(second["recommendation"], first["recommendation"])
        planner.assert_called_once()

    def test_new_event_calls_planner_again(self):
        advisory = (
            {"line": "bakerloo", "planner": "TfL Journey Planner (disruption-aware)"},
            "Advise.",
        )
        with mock.patch.object(
            journey, "route_advisory_for_line", return_value=advisory,
        ) as planner:
            journey_tools.lookup_journey("bakerloo", "route-one")
            journey_tools.lookup_journey("bakerloo", "route-two")
        self.assertEqual(planner.call_count, 2)

    def test_planner_miss_is_model_visible(self):
        with mock.patch.object(journey, "route_advisory_for_line", return_value=None):
            result = json.loads(journey_tools.lookup_journey(
                "bakerloo", "route-miss"))
        self.assertFalse(result["ok"])
        self.assertEqual(result["source"], "tfl")


if __name__ == "__main__":
    unittest.main()
