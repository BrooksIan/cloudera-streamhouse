import os
import unittest
from pathlib import Path
from unittest import mock

import ossie

ROOT = Path(__file__).resolve().parents[1]
MODEL = ROOT / "semantics" / "city-semantics.ossie.yaml"


class ParseModel(unittest.TestCase):
    def test_loads_city_model(self):
        model = ossie.load_model(MODEL)
        self.assertIsNotNone(model)
        assert model is not None
        self.assertEqual(model["name"], "streamhouse_city")
        self.assertEqual(model["version"], "0.3.0.dev0")
        names = [d["name"] for d in model["datasets"]]
        self.assertIn("camera_state", names)
        self.assertIn("corridor_history", names)
        self.assertIn("agent_audit", names)
        for name in (
            "disruption_state",
            "weather_state",
            "air_state",
            "transit_state",
            "appliance_state",
            "incident_state",
            "bus_state",
            "train_state",
        ):
            self.assertIn(name, names)

    def test_folded_instructions(self):
        model = ossie.load_model(MODEL)
        assert model is not None
        instructions = model["ai_context"]["instructions"]
        self.assertIn("freshness_sla_ms", instructions)
        self.assertIn("PENDING_APPROVAL", instructions)

    def test_core_metrics(self):
        summary = ossie.summary(ossie.load_model(MODEL))
        self.assertGreaterEqual(len(summary["metrics"]), 5)
        for name in (
            "sla_breach_count",
            "fleet_fresh_pct",
            "pending_approval_count",
            "corridor_blocked_count",
            "approved_decision_count",
        ):
            self.assertIn(name, summary["metrics"])


class SlaFromModel(unittest.TestCase):
    def test_sla_and_stale_factor(self):
        model = ossie.load_model(MODEL)
        with mock.patch.dict(os.environ, {"FRESHNESS_SLA_MS": ""}, clear=False):
            os.environ.pop("FRESHNESS_SLA_MS", None)
            self.assertEqual(ossie.freshness_sla_ms(model), 600_000)
        self.assertEqual(ossie.stale_factor(model), 2)
        self.assertEqual(ossie.gps_ttl_ms(model), 180_000)
        self.assertEqual(ossie.vision_fresh_ms(model), 600_000)
        self.assertEqual(ossie.heavy_precipitation_mm(model), 1.0)
        self.assertEqual(ossie.strong_wind_kph(model), 40)
        self.assertEqual(ossie.air_poor_bands(model), ("High", "Very High"))
        self.assertTrue(ossie.poor_air("High", model))
        self.assertFalse(ossie.poor_air("Low", model))

    def test_env_overrides_model(self):
        model = ossie.load_model(MODEL)
        with mock.patch.dict(os.environ, {"FRESHNESS_SLA_MS": "120000"}):
            self.assertEqual(ossie.freshness_sla_ms(model), 120_000)

    def test_missing_model_falls_back(self):
        with mock.patch.dict(os.environ, {"FRESHNESS_SLA_MS": ""}, clear=False):
            os.environ.pop("FRESHNESS_SLA_MS", None)
            self.assertEqual(ossie.freshness_sla_ms({}), ossie.DEFAULT_SLA_MS)


class MetricEval(unittest.TestCase):
    def test_breach_sql_uses_governed_sla_function(self):
        model = ossie.load_model(MODEL)
        assert model is not None
        camera = next(d for d in model["datasets"] if d["name"] == "camera_state")
        field = next(f for f in camera["fields"] if f["name"] == "freshness_sla_breach")
        self.assertIn("freshness_sla_ms()", field["expression"]["sql"])
        self.assertNotIn("600000", field["expression"]["sql"])
        dock = next(d for d in model["datasets"] if d["name"] == "dock_state")
        extreme = next(f for f in dock["fields"] if f["name"] == "dock_extreme")
        self.assertIn("bikes = 0", extreme["expression"]["sql"])
        bus = next(d for d in model["datasets"] if d["name"] == "bus_state")
        gps = next(f for f in bus["fields"] if f["name"] == "gps_stale")
        self.assertIn("gps_ttl_ms()", gps["expression"]["sql"])
        air = next(d for d in model["datasets"] if d["name"] == "air_state")
        poor = next(f for f in air["fields"] if f["name"] == "poor_air")
        for band in ossie.air_poor_bands(model):
            self.assertIn(band, poor["expression"]["sql"])

    def test_live_metrics_match_fixture_rows(self):
        model = ossie.load_model(MODEL)
        report = ossie.evaluate_live({
            "camera_state": [
                {"camera_id": "a", "available": True, "capture_ts": "2020-01-01T00:00:00+00:00"},
                {"camera_id": "b", "available": False, "capture_ts": "2099-01-01T00:00:00+00:00"},
                {"camera_id": "c", "available": True, "capture_ts": "2099-01-01T00:00:00+00:00"},
            ],
            "dock_state": [
                {"dock_id": "d1", "bikes": 0, "empty_docks": 4, "total_docks": 4},
                {"dock_id": "d2", "bikes": 3, "empty_docks": 0, "total_docks": 3},
                {"dock_id": "d3", "bikes": 2, "empty_docks": 2, "total_docks": 4},
            ],
            "corridor_state": [],
            "agent_action": [
                {"action_id": "1", "camera_id": "a", "kind": "camera-stale", "status": "PENDING_APPROVAL"},
                {"action_id": "2", "camera_id": "b", "kind": "camera-dead", "status": "EXECUTED"},
            ],
        }, model)
        self.assertTrue(report["ok"], report)
        self.assertEqual(ossie.metric_value(report, "camera_count"), 3)
        self.assertEqual(ossie.metric_value(report, "sla_breach_count"), 2)
        self.assertAlmostEqual(float(ossie.metric_value(report, "fleet_fresh_pct")), 1 / 3, places=4)
        self.assertEqual(ossie.metric_value(report, "extreme_dock_count"), 2)
        self.assertEqual(ossie.metric_value(report, "pending_approval_count"), 1)

    def test_env_sla_rewrites_metric_sql(self):
        model = ossie.load_model(MODEL)
        with mock.patch.dict(os.environ, {"FRESHNESS_SLA_MS": "1"}):
            report = ossie.evaluate_live({
                "camera_state": [
                    {"camera_id": "c", "available": True, "capture_ts": "2026-12-21T15:00:00+00:00"},
                ],
                "dock_state": [],
                "corridor_state": [],
                "agent_action": [],
            }, model, as_of="2026-12-21 15:00:02")
        self.assertEqual(ossie.metric_value(report, "sla_breach_count"), 1)


class ModelNames(unittest.TestCase):
    def test_relationships_and_synonyms(self):
        model = ossie.load_model(MODEL)
        rel = ossie.relationship("observation_to_camera", model)
        self.assertIsNotNone(rel)
        assert rel is not None
        self.assertEqual(rel["from"], "camera_observations")
        self.assertEqual(rel["to"], "camera_state")
        names = ossie.synonyms(model)
        self.assertEqual(names["jamcams"], "camera_state")
        self.assertEqual(names["sla compliance"], "fleet_fresh_pct")
        self.assertEqual(
            names["which cameras breach the freshness sla right now?"],
            "streamhouse_city",
        )
        labels = ossie.metric_labels(model)
        self.assertEqual(labels["sla_breach_count"]["displayName"], "SLA breaches")
        self.assertEqual(labels["fleet_fresh_pct"]["desiredDirection"], "higher_is_better")


class PromptContext(unittest.TestCase):
    def test_drafting_prompt_includes_governed_sla(self):
        model = ossie.load_model(MODEL)
        prompt = ossie.drafting_system_prompt("You are a city agent.", model)
        self.assertIn("Governed semantics:", prompt)
        self.assertIn("600000", prompt)
        self.assertIn("streamhouse_city", prompt)
        self.assertIn("traffic cameras", prompt)


if __name__ == "__main__":
    unittest.main()
