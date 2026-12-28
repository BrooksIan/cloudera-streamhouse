"""Flink SQL history sidecar over the Iceberg tables.

The console BFF is TypeScript; Iceberg history is queried with Flink SQL on
the same cluster that writes the tables. This process owns those batch
queries and returns JSON:
  GET /health
  GET /corridor              — last 24 h of corridor verdicts
  GET /corridor/postmortem   — yesterday + today, including the 14:05 seed
  GET /audit                 — approved HITL decisions from yesterday and today
  GET /camera/{id}           — one camera's observations, last 24 h
  GET /metrics               — Ossie history metrics from the governed YAML
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

PORT = int(os.environ.get("PORT", "8091"))
SQL_CLIENT = os.environ.get("FLINK_SQL_CLIENT", "/opt/flink/bin/sql-client.sh")
QUERY_TIMEOUT_S = int(os.environ.get("HISTORY_QUERY_TIMEOUT_S", "90"))
# Camera ReAct and MCP both read /audit. Cache the last successful payload so
# those repeats do not each start a Flink SQL client on the one free slot.
CACHE_TTL_S = float(os.environ.get("HISTORY_QUERY_CACHE_S", "60"))
CAMERA_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")
DAY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")

CATALOG_SQL = """
SET 'execution.runtime-mode' = 'batch';
SET 'sql-client.execution.result-mode' = 'tableau';

CREATE CATALOG iceberg WITH (
  'type' = 'iceberg',
  'catalog-impl' = 'org.apache.iceberg.jdbc.JdbcCatalog',
  'uri' = 'jdbc:postgresql://iceberg-catalog:5432/iceberg',
  'jdbc.user' = 'iceberg',
  'jdbc.password' = 'iceberg',
  'warehouse' = 's3://iceberg/warehouse',
  'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
  's3.endpoint' = 'http://minio:9000',
  's3.path-style-access' = 'true',
  's3.access-key-id' = 'minioadmin',
  's3.secret-access-key' = 'minioadmin',
  'client.region' = 'us-east-1'
);
"""

_query_lock = threading.Lock()
_fill_lock = threading.Lock()
_result_cache: dict[str, tuple[float, object]] = {}


def cache_clear() -> None:
    _result_cache.clear()


def cache_get(key: str) -> object | None:
    hit = _result_cache.get(key)
    if not hit:
        return None
    stamped, payload = hit
    if time.time() - stamped > CACHE_TTL_S:
        _result_cache.pop(key, None)
        return None
    return payload


def cached(key: str, loader):
    """Return a fresh cached payload, or run loader once for concurrent callers."""
    hit = cache_get(key)
    if hit is not None:
        return hit
    with _fill_lock:
        hit = cache_get(key)
        if hit is not None:
            return hit
        payload = loader()
        _result_cache[key] = (time.time(), payload)
        return payload


def utc_day(offset_days: int = 0) -> str:
    return (datetime.now(timezone.utc) + timedelta(days=offset_days)).strftime("%Y-%m-%d")


def parse_tableau(text: str) -> list[dict[str, str]]:
    """Turn Flink SQL tableau output into a list of row dicts."""
    clean = ANSI_RE.sub("", text)
    rows: list[list[str]] = []
    for raw in clean.splitlines():
        line = raw.strip()
        if not line.startswith("|") or set(line) <= {"|", "+", "-", " "}:
            continue
        cells = [cell.strip() for cell in line.strip("|").split("|")]
        rows.append(cells)
    if len(rows) < 2:
        return []
    headers = rows[0]
    out: list[dict[str, str]] = []
    for cells in rows[1:]:
        if len(cells) != len(headers):
            continue
        out.append({headers[i]: cells[i] for i in range(len(headers))})
    return out


def run_sql(select_sql: str) -> list[dict[str, str]]:
    # ThreadingHTTPServer handles camera, post-mortem, and audit requests
    # together. Write the SQL file under the same lock as the client so a
    # concurrent lookup cannot swap the statement out from under this query.
    with _query_lock:
        sql_path = Path(f"/tmp/history-query-{threading.get_ident()}.sql")
        sql_path.write_text(CATALOG_SQL + "\n" + select_sql.strip() + "\n", encoding="utf-8")
        proc = subprocess.run(
            [SQL_CLIENT, "-f", str(sql_path)],
            capture_output=True,
            text=True,
            timeout=QUERY_TIMEOUT_S,
            check=False,
        )
    output = (proc.stdout or "") + "\n" + (proc.stderr or "")
    if proc.returncode != 0 or "[ERROR]" in output:
        raise RuntimeError(output[-1200:] or f"sql-client exited {proc.returncode}")
    return parse_tableau(output)


def corridor_rows(days: int = 2) -> list[dict[str, str]]:
    start = utc_day(1 - days)
    return run_sql(
        "SELECT appliance_id, verdict, evidence, updated_ts, dt "
        "FROM iceberg.history.iceberg_corridor_history "
        f"WHERE dt >= '{start}' "
        "ORDER BY updated_ts DESC "
        "LIMIT 80"
    )


def yesterday_seed_rows() -> list[dict[str, str]]:
    yesterday = utc_day(-1)
    return run_sql(
        "SELECT appliance_id, verdict, evidence, updated_ts, dt "
        "FROM iceberg.history.iceberg_corridor_history "
        f"WHERE dt = '{yesterday}' AND appliance_id = 'ICEBERG-SEED' "
        "ORDER BY updated_ts ASC "
        "LIMIT 20"
    )


def postmortem_rows() -> dict[str, object]:
    yesterday = utc_day(-1)
    seed = yesterday_seed_rows()
    recent = corridor_rows(days=2)
    seen: set[tuple[str, str, str]] = set()
    rows: list[dict[str, str]] = []
    for row in seed + recent:
        key = (
            row.get("appliance_id") or "",
            row.get("verdict") or "",
            row.get("updated_ts") or "",
        )
        if key in seen:
            continue
        seen.add(key)
        rows.append(row)
    focus_seed = [
        row for row in seed
        if "14:05" in (row.get("updated_ts") or "")
    ]
    blocked = [row for row in rows if row.get("verdict") == "corridor-blocked"]
    focus = (focus_seed or blocked or rows)[:1]
    headline = "No corridor verdicts in Iceberg yet."
    if focus:
        row = focus[0]
        headline = (
            f"{row.get('appliance_id')} was {row.get('verdict')} at "
            f"{row.get('updated_ts')} — {row.get('evidence')}"
        )
    return {
        "beat": "corridor-postmortem",
        "question": "Why was the corridor blocked at 14:05?",
        "headline": headline,
        "yesterday": yesterday,
        "ossieDataset": "corridor_history",
        "ossieModel": None if _ossie().load_model() is None else _ossie().load_model().get("name"),
        "rows": rows[:80],
    }


def audit_rows() -> dict[str, object]:
    start = utc_day(-1)
    rows = run_sql(
        "SELECT action_id, camera_id, decision, actor, outcome, updated_ts, dt "
        "FROM iceberg.history.iceberg_agent_audit "
        f"WHERE dt >= '{start}' AND decision = 'APPROVED' "
        "ORDER BY updated_ts DESC "
        "LIMIT 80"
    )
    return {
        "beat": "approval-audit",
        "question": "Show every action the officer approved this week",
        "headline": f"Latest {len(rows)} approved decisions in Iceberg since {start}",
        "ossieRelationship": "audit_to_camera",
        "ossieDataset": "agent_audit",
        "rows": rows[:80],
    }


def _ossie():
    import sys
    here = Path(__file__).resolve().parent
    for candidate in (here, Path("/agent"), here.parent.parent / "agent"):
        if (candidate / "ossie.py").is_file() and str(candidate) not in sys.path:
            sys.path.insert(0, str(candidate))
    import ossie
    return ossie


def history_metrics() -> dict[str, object]:
    ossie = _ossie()
    model = ossie.load_model()
    sla = ossie.freshness_sla_ms(model)
    values = []
    for metric in ossie.metric_catalog(model):
        if metric.get("scope") != "history":
            continue
        try:
            rows = run_sql(ossie.flink_metric_sql(metric, sla))
            raw = next(iter(rows[0].values()), None) if rows else None
            value: object = raw
            if raw not in (None, "") and metric.get("datatype") in ("Integer", "Float"):
                value = float(raw) if metric.get("datatype") == "Float" else int(float(raw))
            values.append({**metric, "ok": True, "value": value})
        except Exception as error:  # noqa: BLE001 — one metric must not hide the rest
            values.append({**metric, "ok": False, "error": str(error)[:240], "value": None})
    return {
        "ok": all(item.get("ok") for item in values) if values else False,
        "scope": "history",
        "ossieModel": None if model is None else model.get("name"),
        "metrics": values,
    }


def camera_rows(camera_id: str, day: str = "") -> dict[str, object]:
    start = utc_day(-1)
    if day:
        where = f"camera_id = '{camera_id}' AND dt = '{day}'"
        headline = f"observations for {camera_id} on {day}"
    else:
        where = f"camera_id = '{camera_id}' AND dt >= '{start}'"
        headline = f"observations for {camera_id} since {start}"
    rows = run_sql(
        "SELECT camera_id, common_name, available, capture_ts, ingested_at, dt "
        "FROM iceberg.history.iceberg_camera_observations "
        f"WHERE {where} "
        "ORDER BY ingested_at DESC "
        "LIMIT 80"
    )
    return {
        "camera_id": camera_id,
        "day": day or None,
        "headline": f"{len(rows)} {headline}",
        "ossieRelationship": "observation_to_camera",
        "ossieDataset": "camera_observations",
        "rows": rows[:80],
    }


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt: str, *args: object) -> None:
        print(f"[history-query] {self.address_string()} {fmt % args}", flush=True)

    def _send(self, code: int, payload: dict[str, object]) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        try:
            if path == "/health":
                self._send(200, {"ok": True, "engine": "flink-sql", "store": "iceberg"})
                return
            if path == "/corridor":
                hours = parse_qs(parsed.query).get("hours", ["24"])[0]
                days = 2 if hours != "24" else 2
                self._send(200, cached(f"corridor:{days}", lambda: {"rows": corridor_rows(days=days)[:80]}))
                return
            if path == "/corridor/postmortem":
                self._send(200, cached("postmortem", postmortem_rows))
                return
            if path == "/audit":
                self._send(200, cached("audit", audit_rows))
                return
            if path == "/metrics":
                self._send(200, cached("metrics", history_metrics))
                return
            if path.startswith("/camera/"):
                camera_id = path.split("/", 2)[-1]
                if not CAMERA_ID_RE.match(camera_id):
                    self._send(400, {"error": "invalid camera_id"})
                    return
                day = parse_qs(parsed.query).get("day", [""])[0]
                if day and not DAY_RE.match(day):
                    self._send(400, {"error": "invalid day"})
                    return
                self._send(200, cached(f"camera:{camera_id}:{day}", lambda: camera_rows(camera_id, day)))
                return
            self._send(404, {"error": "not found"})
        except subprocess.TimeoutExpired:
            self._send(504, {"error": "Flink SQL history query timed out"})
        except Exception as exc:  # noqa: BLE001 — sidecar must stay up
            self._send(502, {"error": str(exc)[:400]})


def main() -> None:
    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    print(f"[history-query] listening on :{PORT}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
