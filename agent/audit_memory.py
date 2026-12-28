"""Long-term vector memory over compact HITL audit notes.

Chroma is the in-process vector store bundled with Flink Agents 0.4.
Iceberg SQL over iceberg_agent_audit remains the first history tool.
Notes stay card-sized so Kafka tickets do not grow past the broker limit.
"""

from __future__ import annotations

import hashlib
import math
import os
import shutil
import subprocess
import sys
import threading
from typing import Any

DIM = 32
COLLECTION = "city_ops_audit"
MAX_NOTES = int(os.environ.get("CITY_OPS_LTM_MAX") or "400")
MAX_PERSIST_BYTES = 512 * 1024 * 1024
_LOCK = threading.Lock()
_CLIENT = None
_COLLECTION = None


def persist_dir() -> str:
    return (
        os.environ.get("CITY_OPS_LTM_DIR")
        or "/opt/flink/checkpoints/city-ops-ltm"
    )


def embed_text(text: str) -> list[float]:
    """Deterministic bag-of-hash embedding for keyless recall."""
    vec = [0.0] * DIM
    tokens = [tok for tok in (text or "").lower().replace("/", " ").split() if tok]
    if not tokens:
        tokens = ["empty"]
    for tok in tokens:
        digest = hashlib.sha256(tok.encode("utf-8")).digest()
        for i in range(DIM):
            vec[i] += (digest[i] - 128) / 128.0
    norm = math.sqrt(sum(v * v for v in vec)) or 1.0
    return [v / norm for v in vec]


def _file_bytes(path: str) -> int:
    stat = os.stat(path)
    allocated = int(getattr(stat, "st_blocks", 0) or 0) * 512
    return max(int(stat.st_size), allocated)


def _persist_bytes(path: str) -> int:
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            try:
                total += _file_bytes(os.path.join(root, name))
            except OSError:
                continue
    return total


def persist_over_cap(path: str) -> bool:
    return os.path.isdir(path) and _persist_bytes(path) > MAX_PERSIST_BYTES


def _reset_persist(path: str) -> None:
    if os.path.isdir(path):
        shutil.rmtree(path, ignore_errors=True)
    os.makedirs(path, exist_ok=True)


def _drop_collection() -> None:
    global _CLIENT, _COLLECTION
    _CLIENT = None
    _COLLECTION = None


def _ensure_persist_cap(path: str) -> None:
    # Chroma 1.0.21 can grow HNSW link_lists.bin without bound across upserts.
    # A 46G index filled the Docker disk and SIGSEGV'd the TaskManager.
    if not persist_over_cap(path):
        return
    print("[ltm] persist dir exceeded cap; resetting")
    _drop_collection()
    _reset_persist(path)
    if persist_over_cap(path):
        raise RuntimeError("ltm persist still over cap after reset")


def persist_opens(path: str) -> bool:
    """Open Chroma in a child process so a native SIGSEGV cannot kill the worker."""
    script = (
        "import chromadb\n"
        "from chromadb.config import Settings\n"
        "client = chromadb.PersistentClient("
        f"path={path!r}, settings=Settings(anonymized_telemetry=False))\n"
        f"client.get_or_create_collection({COLLECTION!r}).count()\n"
    )
    try:
        proc = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            timeout=20,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    return proc.returncode == 0


def _ensure_persist_opens(path: str) -> None:
    if persist_opens(path):
        return
    print("[ltm] persist open failed; resetting")
    _drop_collection()
    _reset_persist(path)
    if not persist_opens(path):
        raise RuntimeError("ltm persist still fails after reset")


def _collection():
    global _CLIENT, _COLLECTION
    path = persist_dir()
    os.makedirs(path, exist_ok=True)
    if _COLLECTION is not None and not persist_over_cap(path):
        return _COLLECTION
    _ensure_persist_cap(path)
    _ensure_persist_opens(path)
    import chromadb
    from chromadb.config import Settings

    _CLIENT = chromadb.PersistentClient(
        path=path,
        settings=Settings(anonymized_telemetry=False),
    )
    _COLLECTION = _CLIENT.get_or_create_collection(COLLECTION)
    return _COLLECTION


def _trim(col) -> None:
    extra = int(col.count() or 0) - MAX_NOTES
    if extra <= 0:
        return
    got = col.get(include=[])
    ids = [str(item) for item in (got.get("ids") or []) if item]
    if len(ids) > MAX_NOTES:
        col.delete(ids=ids[:-MAX_NOTES])


def note_text(record: dict[str, Any]) -> str:
    bits = [
        str(record.get("kind") or ""),
        str(record.get("camera_id") or ""),
        str(record.get("decision") or record.get("status") or ""),
        str(record.get("actor") or ""),
        str(record.get("outcome") or record.get("recommendation") or "")[:180],
    ]
    return " ".join(bit for bit in bits if bit).strip()[:240]


def remember(record: dict[str, Any]) -> str | None:
    """Index one compact audit or ticket note. Fail open."""
    action_id = str(record.get("action_id") or "").strip()
    text = note_text(record)
    if not action_id or not text:
        return None
    try:
        with _LOCK:
            col = _collection()
            col.upsert(
                ids=[action_id],
                documents=[text],
                embeddings=[embed_text(text)],
                metadatas=[{
                    "kind": str(record.get("kind") or "")[:40],
                    "camera_id": str(record.get("camera_id") or "")[:64],
                    "decision": str(record.get("decision") or record.get("status") or "")[:24],
                }],
            )
            _trim(col)
            path = persist_dir()
            if persist_over_cap(path):
                print("[ltm] persist dir exceeded cap; resetting")
                _drop_collection()
                _reset_persist(path)
        print(f"[ltm] remember {action_id}")
        return action_id
    except Exception as error:  # noqa: BLE001 — memory must not drop the ticket
        print(f"[ltm] remember failed {error}")
        return None


def recall(camera_id: str, kind: str, text: str) -> dict[str, Any] | None:
    """Return one similar past note for this camera or kind."""
    query = " ".join(bit for bit in (kind, camera_id, text) if bit)[:240]
    if not query:
        return None
    try:
        with _LOCK:
            col = _collection()
            if col.count() == 0:
                return None
            kwargs = {
                "query_embeddings": [embed_text(query)],
                "n_results": 1,
            }
            if camera_id:
                kwargs["where"] = {"camera_id": camera_id}
            try:
                got = col.query(**kwargs)
            except Exception:
                kwargs.pop("where", None)
                got = col.query(**kwargs)
            ids = (got.get("ids") or [[]])[0]
            docs = (got.get("documents") or [[]])[0]
            metas = (got.get("metadatas") or [[]])[0]
            if (not ids or not docs) and camera_id:
                got = col.query(
                    query_embeddings=[embed_text(query)],
                    n_results=1,
                )
                ids = (got.get("ids") or [[]])[0]
                docs = (got.get("documents") or [[]])[0]
                metas = (got.get("metadatas") or [[]])[0]
        if not ids or not docs:
            return None
        meta = metas[0] if metas else {}
        return {
            "action_id": str(ids[0]),
            "note": str(docs[0])[:240],
            "kind": str((meta or {}).get("kind") or ""),
            "decision": str((meta or {}).get("decision") or ""),
        }
    except Exception as error:  # noqa: BLE001 — recall is advisory
        print(f"[ltm] recall failed {error}")
        return None
