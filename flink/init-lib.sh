#!/bin/bash
# Copies the stock Flink jars into the shared lib volume and adds the SQL
# Kafka connector. Runs as root because the named-volume root is root-owned;
# jobmanager/taskmanager (user flink) only need read access.
set -euo pipefail
cp -n /opt/flink/lib/* /flink-lib/ 2>/dev/null || true
# PyFlink needs the flink-python jar on the JVM side (ships in /opt).
cp -n /opt/flink/opt/flink-python-*.jar /flink-lib/ 2>/dev/null || true
curl -fsSL -o /flink-lib/flink-sql-connector-kafka-3.3.0-1.20.jar \
  https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar
echo 'flink lib ready'
