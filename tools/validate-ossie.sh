#!/usr/bin/env bash
# Validate semantics/city-semantics.ossie.yaml with the Apache Ossie spec validator.
set -euo pipefail
cd "$(dirname "$0")/.."

MODEL="${1:-semantics/city-semantics.ossie.yaml}"
SCHEMA="semantics/ossie-schema.json"
SRC="${OSSIE_SRC:-/tmp/apache-ossie}"
VENV="${OSSIE_VENV:-/tmp/streamhouse-ossie-venv}"

if [ ! -f "$SRC/validation/validate.py" ]; then
  rm -rf "$SRC"
  git clone --depth 1 https://github.com/apache/ossie.git "$SRC"
fi

if [ ! -x "$VENV/bin/python" ]; then
  python3 -m venv "$VENV"
fi
"$VENV/bin/pip" install -q 'jsonschema>=4.26.0' 'pyyaml>=6.0.3' 'sqlglot>=30.29.0'
"$VENV/bin/python" "$SRC/validation/validate.py" --schema "$SCHEMA" "$MODEL"
