#!/usr/bin/env python3
"""Read one governed Ossie history metric from the demo Iceberg tables.

The YAML is the only metric definition. This beat asks iceberg-query, which
runs the same Flink SQL the console History path uses. Impala can run the
printed SQL later with no second definition.
"""

from __future__ import annotations

import json
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "agent"))

import ossie  # noqa: E402

HISTORY_URL = "http://localhost:8091/metrics"
WANTED = "approved_decision_count"


def main() -> int:
    model = ossie.load_model(ROOT / "semantics" / "city-semantics.ossie.yaml")
    metric = ossie.find_metric(WANTED, model)
    if metric is None:
        print(f"unknown metric {WANTED}", file=sys.stderr)
        return 1
    sql = ossie.flink_metric_sql(metric, ossie.freshness_sla_ms(model))
    with urllib.request.urlopen(HISTORY_URL, timeout=180) as response:
        payload = json.loads(response.read().decode("utf-8"))
    value = None
    for row in payload.get("metrics") or []:
        if row.get("name") == WANTED:
            value = row.get("value")
            break
    print(f"model={None if model is None else model.get('name')}")
    print(f"metric={WANTED}")
    print(f"sql={sql}")
    print(f"value={value}")
    return 0 if value is not None else 1


if __name__ == "__main__":
    raise SystemExit(main())
