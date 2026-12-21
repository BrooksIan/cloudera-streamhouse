#!/bin/bash
# Copies the stock Flink jars into the shared lib volume and adds the SQL
# Kafka connector. Runs as root because the named-volume root is root-owned;
# jobmanager/taskmanager (user flink) only need read access.
set -euo pipefail
# Drop connector jars from a previous Flink line so a leftover volume cannot
# mix 1.20 and 2.3 artifacts after the Phase 1.5 bump.
rm -f /flink-lib/flink-sql-connector-kafka-*.jar /flink-lib/fluss-flink-*.jar \
      /flink-lib/flink-agents-*.jar
cp -n /opt/flink/lib/* /flink-lib/ 2>/dev/null || true
# PyFlink needs the flink-python jar on the JVM side (ships in /opt).
cp -n /opt/flink/opt/flink-python-*.jar /flink-lib/ 2>/dev/null || true
curl -fsSL -o /flink-lib/flink-sql-connector-kafka-5.1.0-2.3.jar \
  https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.3/flink-sql-connector-kafka-5.1.0-2.3.jar
# Fluss Flink connector (current-state tier, phase 0+). Volume persists, so
# only download when missing to keep cold starts light.
if [ ! -f /flink-lib/fluss-flink-2.3-1.0.0.jar ]; then
  curl -fsSL -o /flink-lib/fluss-flink-2.3-1.0.0.jar \
    https://repo1.maven.org/maven2/org/apache/fluss/fluss-flink-2.3/1.0.0/fluss-flink-2.3-1.0.0.jar
fi
# PyFlink Agents jobs register their own thin JARs from the flink-agents
# package. The fat dist JAR must stay out of lib: it shadows Fluss catalog
# classes and fails with NoSuchFieldError TABLE_DATALAKE_DATABASE_NAME.
echo 'flink lib ready'
