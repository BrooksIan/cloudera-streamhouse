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

    def test_env_overrides_model(self):
        model = ossie.load_model(MODEL)
        with mock.patch.dict(os.environ, {"FRESHNESS_SLA_MS": "120000"}):
            self.assertEqual(ossie.freshness_sla_ms(model), 120_000)

    def test_missing_model_falls_back(self):
        with mock.patch.dict(os.environ, {"FRESHNESS_SLA_MS": ""}, clear=False):
            os.environ.pop("FRESHNESS_SLA_MS", None)
            self.assertEqual(ossie.freshness_sla_ms({}), ossie.DEFAULT_SLA_MS)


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
