#!/usr/bin/env bash
# Ask the keyless pull agent a question. It calls the city MCP tools.
# Usage: ./tools/ask-city.sh "What is the freshness of JamCams_00001.01403?"
set -euo pipefail
QUESTION="${1:-}"
URL="${CHAT_URL:-http://localhost:8093/ask}"
if [ -z "$QUESTION" ]; then
  echo "usage: $0 \"<question>\"" >&2
  exit 2
fi
curl -sf "$URL" \
  -H 'Content-Type: application/json' \
  -d "$(QUESTION="$QUESTION" python3 -c 'import json,os; print(json.dumps({"question": os.environ["QUESTION"]}))')"
echo
