"""Pull / chat agent. Keyless questions over the city MCP server.

  POST /ask   {"question": "What is the freshness of JamCams_00001.01403?"}
  GET  /health
"""

from __future__ import annotations

import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

from mcp_client import mcp_url
from planner import ask
from skills import SKILL_NAMES, skills_ready

PORT = int(os.environ.get("PORT", "8093"))


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt: str, *args: object) -> None:
        print(f"[chat] {self.address_string()} {fmt % args}", flush=True)

    def _send(self, code: int, payload: dict[str, object]) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802
        path = urlparse(self.path).path.rstrip("/") or "/"
        if path in ("/health", "/"):
            self._send(200, {
                "ok": True,
                "role": "pull-agent",
                "mcp": mcp_url(),
                "skills": list(SKILL_NAMES) if skills_ready() else [],
            })
            return
        self._send(404, {"ok": False, "error": "not found"})

    def do_POST(self) -> None:  # noqa: N802
        path = urlparse(self.path).path.rstrip("/") or "/"
        if path != "/ask":
            self._send(404, {"ok": False, "error": "not found"})
            return
        length = int(self.headers.get("Content-Length") or "0")
        raw = self.rfile.read(length) if length else b"{}"
        try:
            body = json.loads(raw.decode("utf-8"))
        except json.JSONDecodeError:
            self._send(400, {"ok": False, "error": "invalid JSON"})
            return
        question = str((body or {}).get("question") or "")
        if not question.strip():
            self._send(400, {"ok": False, "error": "question is required"})
            return
        result = ask(question)
        self._send(200 if result.get("ok") else 422, result)


def main() -> None:
    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    print(f"[chat] pull agent listening on :{PORT}/ask", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
