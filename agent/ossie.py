"""Load the Streamhouse Ossie semantic model and evaluate its metrics.

Stdlib only so host unit tests and the PyFlink image need no extra packages.
The YAML subset covers the city-semantics document: mappings, lists, folded
scalars, quoted strings, and comments. Runtime consumers read SLA numbers
and ai_context from this one file. Metric SQL is rewritten onto SQLite so
the console, MCP, and pull agent share one evaluated number.
"""

from __future__ import annotations

import os
import re
import sqlite3
from pathlib import Path
from typing import Any

DEFAULT_SLA_MS = 600_000.0
DEFAULT_STALE_FACTOR = 2.0
DEFAULT_GPS_TTL_MS = 180_000.0
DEFAULT_VISION_FRESH_MS = 600_000.0
DEFAULT_HEAVY_PRECIP_MM = 1.0
DEFAULT_STRONG_WIND_KPH = 40.0
DEFAULT_AIR_POOR_BANDS = ("High", "Very High")
MODEL_NAME = "city-semantics.ossie.yaml"


def model_candidates() -> list[Path]:
    env = (os.environ.get("OSSIE_MODEL_PATH") or "").strip()
    here = Path(__file__).resolve().parent
    paths: list[Path] = []
    if env:
        paths.append(Path(env))
    paths.extend([
        Path("/semantics") / MODEL_NAME,
        here / MODEL_NAME,
        here.parent / "semantics" / MODEL_NAME,
        Path.cwd() / "semantics" / MODEL_NAME,
    ])
    return paths


def find_model_path() -> Path | None:
    for path in model_candidates():
        if path.is_file():
            return path
    return None


def _strip_comment(line: str) -> str:
    in_single = False
    in_double = False
    for i, ch in enumerate(line):
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif ch == "#" and not in_single and not in_double:
            if i == 0 or line[i - 1].isspace():
                return line[:i].rstrip()
    return line.rstrip()


def _parse_scalar(raw: str) -> Any:
    text = raw.strip()
    if text == "" or text in ("null", "Null", "NULL", "~"):
        return None
    if text in ("true", "True", "TRUE"):
        return True
    if text in ("false", "False", "FALSE"):
        return False
    if len(text) >= 2 and text[0] == text[-1] and text[0] in ("'", '"'):
        return text[1:-1]
    try:
        if text.startswith("0") and text not in ("0",) and not text.startswith("0."):
            raise ValueError
        if any(ch in text for ch in ".eE"):
            return float(text)
        return int(text)
    except ValueError:
        return text


def _indent(line: str) -> int:
    return len(line) - len(line.lstrip(" "))


class _Parser:
    def __init__(self, text: str) -> None:
        self.lines: list[tuple[int, str]] = []
        for raw in text.splitlines():
            stripped = _strip_comment(raw)
            if not stripped.strip():
                continue
            self.lines.append((_indent(stripped), stripped.strip()))
        self.i = 0

    def peek(self) -> tuple[int, str] | None:
        if self.i >= len(self.lines):
            return None
        return self.lines[self.i]

    def parse(self) -> Any:
        if not self.lines:
            return {}
        value = self._parse_block(self.lines[0][0])
        if self.i != len(self.lines):
            raise ValueError(f"unparsed Ossie YAML at line content: {self.lines[self.i][1]}")
        return value

    def _parse_block(self, indent: int) -> Any:
        current = self.peek()
        if current is None:
            return None
        if current[1].startswith("- "):
            return self._parse_list(indent)
        return self._parse_map(indent)

    def _parse_map(self, indent: int) -> dict[str, Any]:
        result: dict[str, Any] = {}
        while True:
            current = self.peek()
            if current is None or current[0] < indent:
                break
            if current[0] > indent:
                raise ValueError(f"unexpected indent in mapping: {current[1]}")
            if current[1].startswith("- "):
                break
            key, sep, rest = current[1].partition(":")
            if not sep:
                raise ValueError(f"expected mapping key: {current[1]}")
            key = key.strip()
            rest = rest.strip()
            self.i += 1
            result[key] = self._parse_value(rest, indent)
        return result

    def _parse_list(self, indent: int) -> list[Any]:
        result: list[Any] = []
        while True:
            current = self.peek()
            if current is None or current[0] < indent:
                break
            if current[0] > indent:
                raise ValueError(f"unexpected indent in list: {current[1]}")
            if not current[1].startswith("- "):
                break
            item = current[1][2:].strip()
            self.i += 1
            if item == "":
                nxt = self.peek()
                if nxt is None or nxt[0] <= indent:
                    result.append(None)
                else:
                    result.append(self._parse_block(nxt[0]))
                continue
            if ":" in item and not item.startswith(("'", '"')):
                key, sep, rest = item.partition(":")
                mapping: dict[str, Any] = {key.strip(): self._parse_value(rest.strip(), indent)}
                nxt = self.peek()
                if nxt is not None and nxt[0] > indent and not nxt[1].startswith("- "):
                    mapping.update(self._parse_map(nxt[0]))
                result.append(mapping)
                continue
            result.append(self._parse_value(item, indent))
        return result

    def _parse_value(self, rest: str, indent: int) -> Any:
        if rest in (">", "|", ">-", "|-", ">+", "|+"):
            return self._parse_folded(indent, folded=rest.startswith(">"))
        if rest != "":
            return _parse_scalar(rest)
        nxt = self.peek()
        if nxt is None or nxt[0] <= indent:
            return None
        return self._parse_block(nxt[0])

    def _parse_folded(self, indent: int, folded: bool) -> str:
        parts: list[str] = []
        while True:
            current = self.peek()
            if current is None or current[0] <= indent:
                break
            parts.append(current[1])
            self.i += 1
        if folded:
            return " ".join(parts).strip()
        return "\n".join(parts).strip()


def parse_yaml(text: str) -> Any:
    return _Parser(text).parse()


def load_model(path: Path | None = None) -> dict[str, Any] | None:
    target = path or find_model_path()
    if target is None:
        return None
    data = parse_yaml(target.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"Ossie model {target} is not a mapping")
    return data


def _streamhouse(model: dict[str, Any] | None) -> dict[str, Any]:
    if not model:
        return {}
    for entry in model.get("nonportable_extensions") or []:
        if isinstance(entry, dict) and entry.get("vendor_name") == "STREAMHOUSE":
            data = entry.get("data") or {}
            return data if isinstance(data, dict) else {}
    return {}


def _ai_instructions(value: Any) -> str:
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, dict):
        return str(value.get("instructions") or "").strip()
    return ""


def freshness_sla_ms(model: dict[str, Any] | None = None) -> float:
    env = (os.environ.get("FRESHNESS_SLA_MS") or "").strip()
    if env:
        return float(env)
    loaded = model if model is not None else load_model()
    raw = _streamhouse(loaded).get("freshness_sla_ms")
    if raw is None:
        return DEFAULT_SLA_MS
    return float(raw)


def stale_factor(model: dict[str, Any] | None = None) -> float:
    loaded = model if model is not None else load_model()
    raw = _streamhouse(loaded).get("stale_factor")
    if raw is None:
        return DEFAULT_STALE_FACTOR
    return float(raw)


def _extension_number(key: str, default: float, env_name: str | None = None, model: dict[str, Any] | None = None) -> float:
    if env_name:
        env = (os.environ.get(env_name) or "").strip()
        if env:
            return float(env)
    loaded = model if model is not None else load_model()
    raw = _streamhouse(loaded).get(key)
    if raw is None:
        return default
    return float(raw)


def gps_ttl_ms(model: dict[str, Any] | None = None) -> float:
    return _extension_number("gps_ttl_ms", DEFAULT_GPS_TTL_MS, "GPS_TTL_MS", model)


def vision_fresh_ms(model: dict[str, Any] | None = None) -> float:
    return _extension_number("vision_fresh_ms", DEFAULT_VISION_FRESH_MS, "VISION_FRESH_MS", model)


def heavy_precipitation_mm(model: dict[str, Any] | None = None) -> float:
    return _extension_number("heavy_precipitation_mm", DEFAULT_HEAVY_PRECIP_MM, None, model)


def strong_wind_kph(model: dict[str, Any] | None = None) -> float:
    return _extension_number("strong_wind_kph", DEFAULT_STRONG_WIND_KPH, None, model)


def air_poor_bands(model: dict[str, Any] | None = None) -> tuple[str, ...]:
    loaded = model if model is not None else load_model()
    raw = _streamhouse(loaded).get("air_poor_bands")
    if isinstance(raw, list):
        bands = tuple(str(item).strip() for item in raw if str(item).strip())
        return bands or DEFAULT_AIR_POOR_BANDS
    if isinstance(raw, str) and raw.strip():
        bands = tuple(part.strip() for part in raw.split(",") if part.strip())
        return bands or DEFAULT_AIR_POOR_BANDS
    return DEFAULT_AIR_POOR_BANDS


def poor_air(band: Any, model: dict[str, Any] | None = None) -> bool:
    return str(band or "").strip() in air_poor_bands(model)


def relationships(model: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    loaded = model if model is not None else load_model()
    rows: list[dict[str, Any]] = []
    for rel in (loaded or {}).get("relationships") or []:
        if isinstance(rel, dict) and rel.get("name"):
            rows.append(rel)
    return rows


def relationship(name: str, model: dict[str, Any] | None = None) -> dict[str, Any] | None:
    wanted = (name or "").strip()
    for rel in relationships(model):
        if rel.get("name") == wanted:
            return rel
    return None


def synonyms(model: dict[str, Any] | None = None) -> dict[str, str]:
    """Map lowercase synonym or example phrase to an Ossie dataset or metric name."""
    loaded = model if model is not None else load_model()
    found: dict[str, str] = {}
    if not loaded:
        return found

    def add(target: str, context: Any) -> None:
        if isinstance(context, dict):
            for item in context.get("synonyms") or []:
                if isinstance(item, str) and item.strip():
                    found[item.strip().lower()] = target
            for item in context.get("examples") or []:
                if isinstance(item, str) and item.strip():
                    found[item.strip().lower()] = target

    add(str(loaded.get("name") or "model"), loaded.get("ai_context"))
    for dataset in loaded.get("datasets") or []:
        if isinstance(dataset, dict) and dataset.get("name"):
            add(str(dataset["name"]), dataset.get("ai_context"))
            for metric in dataset.get("metrics") or []:
                if isinstance(metric, dict) and metric.get("name"):
                    add(str(metric["name"]), metric.get("ai_context"))
    for metric in loaded.get("metrics") or []:
        if isinstance(metric, dict) and metric.get("name"):
            add(str(metric["name"]), metric.get("ai_context"))
    return found


def metric_labels(model: dict[str, Any] | None = None) -> dict[str, dict[str, Any]]:
    loaded = model if model is not None else load_model()
    labels: dict[str, dict[str, Any]] = {}
    for metric in metric_catalog(loaded):
        name = str(metric.get("name") or "")
        if not name:
            continue
        source = None
        for dataset in (loaded or {}).get("datasets") or []:
            if not isinstance(dataset, dict):
                continue
            for item in dataset.get("metrics") or []:
                if isinstance(item, dict) and item.get("name") == name:
                    source = item
        if source is None:
            for item in (loaded or {}).get("metrics") or []:
                if isinstance(item, dict) and item.get("name") == name:
                    source = item
        meta = source.get("extended_metadata") if isinstance(source, dict) else {}
        labels[name] = {
            "displayName": (source or {}).get("display_name") or name,
            "desiredDirection": (meta or {}).get("desired_direction") if isinstance(meta, dict) else None,
        }
    return labels


def drafting_context(model: dict[str, Any] | None = None) -> str:
    loaded = model if model is not None else load_model()
    if not loaded:
        return ""
    bits = [_ai_instructions(loaded.get("ai_context"))]
    sla = freshness_sla_ms(loaded)
    bits.append(
        f"Governed freshness SLA is {int(sla)} ms "
        f"({int(sla / 60_000)} minutes) from Ossie model {loaded.get('name')}."
    )
    camera = None
    for dataset in loaded.get("datasets") or []:
        if isinstance(dataset, dict) and dataset.get("name") == "camera_state":
            camera = dataset
            break
    if camera:
        cam_ai = _ai_instructions(camera.get("ai_context"))
        if cam_ai:
            bits.append(cam_ai)
    return " ".join(bit for bit in bits if bit)


def drafting_system_prompt(base: str, model: dict[str, Any] | None = None) -> str:
    context = drafting_context(model)
    if not context:
        return base
    return f"{base} Governed semantics: {context}"


def summary(model: dict[str, Any] | None = None) -> dict[str, Any]:
    loaded = model if model is not None else load_model()
    path = find_model_path()
    if not loaded:
        return {
            "loaded": False,
            "path": None,
            "freshnessSlaMs": int(freshness_sla_ms(None)),
            "staleFactor": int(stale_factor(None)),
        }
    metrics: list[str] = []
    for metric in loaded.get("metrics") or []:
        if isinstance(metric, dict) and metric.get("name"):
            metrics.append(str(metric["name"]))
    datasets: list[str] = []
    for dataset in loaded.get("datasets") or []:
        if not isinstance(dataset, dict):
            continue
        if dataset.get("name"):
            datasets.append(str(dataset["name"]))
        for metric in dataset.get("metrics") or []:
            if isinstance(metric, dict) and metric.get("name"):
                metrics.append(str(metric["name"]))
    streamhouse = _streamhouse(loaded)
    return {
        "loaded": True,
        "path": str(path) if path else None,
        "name": loaded.get("name"),
        "version": loaded.get("version"),
        "modelVersion": streamhouse.get("model_version"),
        "description": loaded.get("description"),
        "instructions": _ai_instructions(loaded.get("ai_context")),
        "freshnessSlaMs": int(freshness_sla_ms(loaded)),
        "staleFactor": int(stale_factor(loaded)),
        "gpsTtlMs": int(gps_ttl_ms(loaded)),
        "visionFreshMs": int(vision_fresh_ms(loaded)),
        "airPoorBands": list(air_poor_bands(loaded)),
        "groupLabels": _streamhouse(loaded).get("group_labels") or {},
        "metricLabels": metric_labels(loaded),
        "relationships": [str(rel.get("name")) for rel in relationships(loaded)],
        "datasets": datasets,
        "metrics": metrics,
    }


LIVE_DATASETS = frozenset({"camera_state", "dock_state", "corridor_state", "agent_action"})
HISTORY_DATASETS = frozenset({"corridor_history", "agent_audit", "camera_observations"})
LOOKUP_TABLE = {
    "camera_state": "cameras",
    "dock_state": "docks",
    "corridor_state": "corridors",
    "agent_action": "actions",
}
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_DATEDIFF_MS = re.compile(
    r"DATEDIFF\(\s*second\s*,\s*([A-Za-z_][A-Za-z0-9_]*)\s*,\s*CURRENT_TIMESTAMP\s*\)\s*\*\s*1000",
    re.IGNORECASE,
)


def eval_enabled() -> bool:
    return (os.environ.get("OSSIE_EVAL") or "1").strip() != "0"


def metric_catalog(model: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    loaded = model if model is not None else load_model()
    if not loaded:
        return []
    rows: list[dict[str, Any]] = []
    for dataset in loaded.get("datasets") or []:
        if not isinstance(dataset, dict) or not dataset.get("name"):
            continue
        dataset_name = str(dataset["name"])
        for metric in dataset.get("metrics") or []:
            if isinstance(metric, dict) and metric.get("name"):
                rows.append(_metric_row(metric, dataset_name, str(dataset.get("source") or "")))
    for metric in loaded.get("metrics") or []:
        if isinstance(metric, dict) and metric.get("name"):
            rows.append(_metric_row(metric, None, ""))
    return rows


def _metric_row(metric: dict[str, Any], dataset: str | None, source: str) -> dict[str, Any]:
    expression = metric.get("expression") if isinstance(metric.get("expression"), dict) else {}
    return {
        "name": str(metric["name"]),
        "dataset": dataset,
        "source": source,
        "sql": str(expression.get("sql") or ""),
        "datatype": metric.get("datatype"),
        "description": metric.get("description"),
        "displayName": metric.get("display_name") or metric.get("name"),
        "scope": "history" if dataset in HISTORY_DATASETS else "live",
    }


def find_metric(name: str, model: dict[str, Any] | None = None) -> dict[str, Any] | None:
    wanted = (name or "").strip()
    for row in metric_catalog(model):
        if row["name"] == wanted:
            return row
    return None


def _sqlite_clock(as_of: Any) -> str:
    if as_of is None:
        return "now"
    if hasattr(as_of, "strftime"):
        stamp = as_of.strftime("%Y-%m-%d %H:%M:%S")
    else:
        stamp = str(as_of).replace("T", " ").replace("Z", "")[:19]
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", stamp):
        return "now"
    return stamp


def rewrite_sql(sql: str, sla_ms: float, dialect: str = "sqlite", as_of: Any = None) -> str:
    text = (sql or "").strip()
    text = text.replace("freshness_sla_ms()", str(int(sla_ms)))
    text = text.replace("gps_ttl_ms()", str(int(gps_ttl_ms())))
    text = text.replace("vision_fresh_ms()", str(int(vision_fresh_ms())))
    text = text.replace("heavy_precipitation_mm()", str(heavy_precipitation_mm()))
    text = text.replace("strong_wind_kph()", str(strong_wind_kph()))
    if dialect == "flink":
        return text
    clock = _sqlite_clock(as_of)
    quoted = f"'{clock}'" if clock != "now" else "'now'"
    text = _DATEDIFF_MS.sub(
        rf"CAST((julianday({quoted}) - julianday(\1)) * 86400000 AS INTEGER)",
        text,
    )
    text = re.sub(r"\bCURRENT_TIMESTAMP\b", f"datetime({quoted})", text, flags=re.IGNORECASE)
    text = re.sub(r"\bFALSE\b", "0", text, flags=re.IGNORECASE)
    text = re.sub(r"\bTRUE\b", "1", text, flags=re.IGNORECASE)
    return text


def _dataset(model: dict[str, Any], name: str) -> dict[str, Any] | None:
    for dataset in model.get("datasets") or []:
        if isinstance(dataset, dict) and dataset.get("name") == name:
            return dataset
    return None


def _field_sql(field: dict[str, Any], sla_ms: float, as_of: Any = None) -> str:
    expression = field.get("expression") if isinstance(field.get("expression"), dict) else {}
    sql = str(expression.get("sql") or field.get("name") or "")
    return rewrite_sql(sql, sla_ms, "sqlite", as_of)


def _coerce(value: Any) -> Any:
    if isinstance(value, bool):
        return 1 if value else 0
    if isinstance(value, str) and value.strip().lower() in {"true", "false"}:
        return 1 if value.strip().lower() == "true" else 0
    return value


def _load_table(conn: sqlite3.Connection, table: str, rows: list[dict[str, Any]]) -> None:
    if not _IDENT.match(table):
        raise ValueError(f"invalid table {table}")
    columns: list[str] = []
    seen: set[str] = set()
    for row in rows:
        for key in row:
            if _IDENT.match(str(key)) and key not in seen:
                seen.add(str(key))
                columns.append(str(key))
    if not columns:
        columns = ["_empty"]
    conn.execute(f"CREATE TABLE {table} ({', '.join(columns)})")
    if not rows or columns == ["_empty"]:
        return
    placeholders = ", ".join("?" for _ in columns)
    conn.executemany(
        f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders})",
        [tuple(_coerce(row.get(column)) for column in columns) for row in rows],
    )


def _create_view(
    conn: sqlite3.Connection,
    dataset: dict[str, Any],
    sla_ms: float,
    as_of: Any = None,
) -> None:
    name = str(dataset.get("name") or "")
    if not _IDENT.match(name):
        raise ValueError(f"invalid dataset {name}")
    source = f"{name}_src"
    fields = [field for field in (dataset.get("fields") or []) if isinstance(field, dict) and field.get("name")]
    if not fields:
        conn.execute(f"CREATE VIEW {name} AS SELECT * FROM {source}")
        return
    selects = []
    for field in fields:
        field_name = str(field["name"])
        if not _IDENT.match(field_name):
            raise ValueError(f"invalid field {field_name}")
        selects.append(f"{_field_sql(field, sla_ms, as_of)} AS {field_name}")
    conn.execute(f"CREATE VIEW {name} AS SELECT {', '.join(selects)} FROM {source}")


def evaluate_live(
    tables: dict[str, list[dict[str, Any]]],
    model: dict[str, Any] | None = None,
    as_of: Any = None,
) -> dict[str, Any]:
    """Evaluate live Ossie metrics against Fluss lookup rows."""
    loaded = model if model is not None else load_model()
    if not loaded:
        return {"ok": False, "error": "Ossie model not loaded", "metrics": []}
    sla = freshness_sla_ms(loaded)
    conn = sqlite3.connect(":memory:")
    try:
        for dataset_name in LIVE_DATASETS:
            dataset = _dataset(loaded, dataset_name)
            if dataset is None:
                continue
            rows = [dict(row) for row in (tables.get(dataset_name) or [])]
            declared = [
                str(field["name"])
                for field in (dataset.get("fields") or [])
                if isinstance(field, dict) and field.get("name")
            ]
            if rows:
                for row in rows:
                    for name in declared:
                        row.setdefault(name, None)
            elif declared:
                rows = [{name: None for name in declared}]
                _load_table(conn, f"{dataset_name}_src", rows)
                conn.execute(f"DELETE FROM {dataset_name}_src")
                _create_view(conn, dataset, sla, as_of)
                continue
            _load_table(conn, f"{dataset_name}_src", rows)
            _create_view(conn, dataset, sla, as_of)
        values = []
        for metric in metric_catalog(loaded):
            if metric["scope"] != "live":
                continue
            sql = rewrite_sql(metric["sql"], sla, "sqlite", as_of)
            dataset = metric["dataset"] or _referenced_dataset(sql)
            if dataset:
                query = f"SELECT {sql} AS value FROM {dataset}"
            else:
                query = f"SELECT {sql} AS value"
            try:
                row = conn.execute(query).fetchone()
                value = None if row is None else row[0]
                if value is None and metric.get("datatype") == "Integer":
                    value = 0
            except sqlite3.Error as error:
                values.append({**metric, "ok": False, "error": str(error), "value": None})
                continue
            values.append({**metric, "ok": True, "value": value})
        return {
            "ok": all(item.get("ok") for item in values) if values else False,
            "ossieModel": loaded.get("name"),
            "freshnessSlaMs": int(sla),
            "scope": "live",
            "metrics": values,
        }
    finally:
        conn.close()


def _referenced_dataset(sql: str) -> str | None:
    for name in LIVE_DATASETS:
        if re.search(rf"\b{name}\.", sql):
            return name
    return None


def metric_value(report: dict[str, Any], name: str) -> Any:
    for row in report.get("metrics") or []:
        if row.get("name") == name and row.get("ok"):
            return row.get("value")
    return None


def flink_metric_sql(metric: dict[str, Any], sla_ms: float) -> str:
    sql = rewrite_sql(str(metric.get("sql") or ""), sla_ms, "flink")
    source = str(metric.get("source") or "")
    if not source:
        raise ValueError(f"metric {metric.get('name')} has no Iceberg source")
    return f"SELECT {sql} AS `{metric['name']}` FROM {source}"

