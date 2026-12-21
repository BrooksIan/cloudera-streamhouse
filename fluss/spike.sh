#!/bin/bash
# Phase 0 decision gate (docs/design.md section 10.5): does the stock Fluss
# Flink connector run a PK-table round-trip (upsert + point lookup) on our
# existing Flink 2.3 cluster?
#
# SPIKE PASS = the point lookup returns the latest upsert for the key
# (last-wins semantics confirmed). Anything else = SPIKE FAIL and, per the
# build plan, the Fluss phase stops here with the failure recorded.
# spike.sql writes the two CAM-1 upserts as separate INSERTs: Flink 2.3
# keeps the first row when one VALUES statement repeats a primary key.
#
# This container bypasses the image docker-entrypoint, so fold
# FLINK_PROPERTIES into the config files by hand (same as submit-job.sh).
set -uo pipefail

# The image entrypoint applies FLINK_PROPERTIES to config.yaml before exec'ing
# this script; appending again produces a duplicate YAML key that makes every
# sql-client invocation fail to start. Only append when missing.
if ! grep -q 'rest.address' /opt/flink/conf/config.yaml 2>/dev/null; then
  printf '%s\n' "${FLINK_PROPERTIES:-}" >> /opt/flink/conf/config.yaml 2>/dev/null \
    || printf '%s\n' "${FLINK_PROPERTIES:-}" >> /opt/flink/conf/flink-conf.yaml
fi

echo "=== Phase 0 spike: Fluss PK round-trip (flink $(flink --version 2>/dev/null | grep -o 'Version: [^,]*')) ==="

if ! /opt/flink/bin/sql-client.sh -f /spike/spike.sql; then
  echo "SPIKE FAIL: DDL/insert script failed (see sql-client output above)"
  exit 1
fi

echo "insert submitted; polling the point lookup for the latest upsert..."
out=""
for _ in $(seq 1 45); do
  out=$(/opt/flink/bin/sql-client.sh -f /spike/spike-verify.sql 2>&1 || true)
  if echo "$out" | grep -q 'second write'; then
    echo "$out" | grep -A4 -- '---' | head -8
    echo "SPIKE PASS: point lookup returned the latest upsert (last-wins confirmed)"
    exit 0
  fi
  sleep 2
done

echo "$out"
echo "SPIKE FAIL: point lookup never returned the latest upsert"
exit 1
