"""Load the Streamhouse Ossie semantic model.

Stdlib only so host unit tests and the PyFlink image need no extra packages.
The YAML subset covers the city-semantics document: mappings, lists, folded
scalars, quoted strings, and comments. Runtime consumers read SLA numbers
and ai_context from this one file.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

DEFAULT_SLA_MS = 600_000.0
DEFAULT_STALE_FACTOR = 2.0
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
        "datasets": datasets,
        "metrics": metrics,
    }
