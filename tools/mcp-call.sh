#!/usr/bin/env bash
# Call one Streamhouse MCP tool over Streamable HTTP.
# Usage: ./tools/mcp-call.sh city_camera_state '{"camera_id":"JamCams_00001.00001"}'
set -euo pipefail
TOOL="${1:-}"
if [ $# -ge 2 ]; then
  ARGS="$2"
else
  ARGS="{}"
fi
URL="${MCP_URL:-http://localhost:8092/mcp}"
if [ -z "$TOOL" ]; then
  echo "usage: $0 <tool> [json-args]" >&2
  exit 2
fi
curl -sf "$URL" \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"streamhouse-cli","version":"0"}}}' \
  >/dev/null
curl -sf "$URL" \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  -d "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"$TOOL\",\"arguments\":$ARGS}}" \
  | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d["result"]["content"][0]["text"])'
