"""Streamhouse city MCP server.

Transports:
  python server.py              Streamable HTTP on PORT (default 8092), path /mcp
  python server.py --stdio      stdio for desktop MCP hosts

Reads reuse fluss/lookup and iceberg/query. The only write is agent_decide
through the BFF HITL gate.
"""

from __future__ import annotations

import json
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

from city_tools import bff_base, history_base, lookup_base, ossie_sla
from protocol import SERVER_INFO, handle_body

PORT = int(os.environ.get("PORT", "8092"))


def _health() -> dict[str, object]:
    sla = ossie_sla()
    return {
        "ok": True,
        "server": SERVER_INFO["name"],
        "lookup": lookup_base(),
        "history": history_base(),
        "hitl": bff_base(),
        "ossieModel": sla["ossieModel"],
        "freshnessSlaMs": sla["freshnessSlaMs"],
        "transport": "streamable-http",
        "path": "/mcp",
        "readPath": "/mcp/read",
    }


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt: str, *args: object) -> None:
        print(f"[mcp] {self.address_string()} {fmt % args}", flush=True)

    def _send(self, code: int, payload: object, content_type: str = "application/json") -> None:
        body = b"" if payload is None else json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Accept, Mcp-Session-Id")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.end_headers()
        if body:
            self.wfile.write(body)

    def do_OPTIONS(self) -> None:  # noqa: N802
        self._send(204, None)

    def do_GET(self) -> None:  # noqa: N802
        path = urlparse(self.path).path.rstrip("/") or "/"
        if path in ("/health", "/"):
            self._send(200, _health())
            return
        if path in ("/mcp", "/mcp/read"):
            self._send(405, {"error": f"POST JSON-RPC to {path}"})
            return
        self._send(404, {"error": "not found"})

    def do_POST(self) -> None:  # noqa: N802
        path = urlparse(self.path).path.rstrip("/") or "/"
        if path not in ("/mcp", "/mcp/read"):
            self._send(404, {"error": "not found"})
            return
        length = int(self.headers.get("Content-Length") or "0")
        raw = self.rfile.read(length) if length else b"{}"
        reply = handle_body(raw, read_only=(path == "/mcp/read"))
        if reply is None:
            self._send(202, None)
            return
        self._send(200, reply)


def run_stdio() -> None:
    for line in sys.stdin:
        text = line.strip()
        if not text:
            continue
        reply = handle_body(text)
        if reply is None:
            continue
        sys.stdout.write(json.dumps(reply) + "\n")
        sys.stdout.flush()


def run_http() -> None:
    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    print(f"[mcp] streamhouse-city listening on :{PORT}/mcp", flush=True)
    server.serve_forever()


def main() -> None:
    if "--stdio" in sys.argv:
        run_stdio()
        return
    run_http()


if __name__ == "__main__":
    main()
