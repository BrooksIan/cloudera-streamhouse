"""Long-term vector memory over compact HITL audit notes.

Chroma is the in-process vector store bundled with Flink Agents 0.4.
Iceberg SQL over iceberg_agent_audit remains the first history tool.
Notes stay card-sized so Kafka tickets do not grow past the broker limit.
"""

from __future__ import annotations

import hashlib
import math
import os
import threading
from typing import Any

DIM = 32
COLLECTION = "city_ops_audit"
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


def _collection():
    global _CLIENT, _COLLECTION
    if _COLLECTION is not None:
        return _COLLECTION
    import chromadb

    path = persist_dir()
    os.makedirs(path, exist_ok=True)
    _CLIENT = chromadb.PersistentClient(path=path)
    _COLLECTION = _CLIENT.get_or_create_collection(COLLECTION)
    return _COLLECTION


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
