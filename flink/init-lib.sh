#!/bin/bash
# Copies the stock Flink jars into the shared lib volume and adds the SQL
# Kafka connector. Runs as root because the named-volume root is root-owned;
# jobmanager/taskmanager (user flink) only need read access.
set -euo pipefail
# Drop connector jars from a previous Flink line so a leftover volume cannot
# mix 1.20 and 2.3 artifacts after the Phase 1.5 bump.
rm -f /flink-lib/flink-sql-connector-kafka-*.jar /flink-lib/fluss-flink-*.jar \
      /flink-lib/flink-agents-*.jar /flink-lib/fluss-lake-*.jar \
      /flink-lib/fluss-flink-tiering-*.jar
cp -n /opt/flink/lib/* /flink-lib/ 2>/dev/null || true
# Shared checkpoint volume is mounted here only so this root init can make it
# writable for the Flink user on jobmanager/taskmanager.
if [ -d /flink-checkpoints ]; then
  chmod 777 /flink-checkpoints
fi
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
# PK snapshot reads fetch kv files from remote storage (s3://). The Flink
# connector needs Fluss's own S3 filesystem plugin; Flink's s3-fs jars do
# not register the Fluss scheme.
if [ ! -f /flink-lib/fluss-fs-s3-1.0.0.jar ]; then
  curl -fsSL -o /flink-lib/fluss-fs-s3-1.0.0.jar \
    https://repo1.maven.org/maven2/org/apache/fluss/fluss-fs-s3/1.0.0/fluss-fs-s3-1.0.0.jar
fi
# Iceberg history tier (Phase 3). JDBC catalog + S3FileIO on MinIO.
# Fluss 1.0 lake tiering is pinned to Iceberg 1.10.1 and would rewrite the
# current-state PK tables; the design Iceberg tables are append history, so
# the Flink SQL append job is the Phase 3 path. Phase 6.8 confirmed that
# mixing the lake 1.10.1 jars onto this volume breaks History reads.
# Drop leftover Iceberg jars from a previous pin so a persisted volume
# cannot mix runtimes.
rm -f /flink-lib/iceberg-aws-1.10.1.jar /flink-lib/fluss-lake-iceberg-*.jar \
      /flink-lib/fluss-flink-tiering-*.jar
for jar in /flink-lib/iceberg-flink-runtime-*.jar /flink-lib/iceberg-aws-bundle-*.jar \
           /flink-lib/hadoop-apache-*.jar; do
  [ -e "$jar" ] || continue
  case "$jar" in
    */iceberg-flink-runtime-2.3-1.12.0.jar|*/iceberg-aws-bundle-1.12.0.jar|*/hadoop-apache-3.3.5-2.jar) ;;
    *) rm -f "$jar" ;;
  esac
done
if [ ! -f /flink-lib/iceberg-flink-runtime-2.3-1.12.0.jar ]; then
  curl -fsSL -o /flink-lib/iceberg-flink-runtime-2.3-1.12.0.jar \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-flink-runtime-2.3/1.12.0/iceberg-flink-runtime-2.3-1.12.0.jar
fi
if [ ! -f /flink-lib/iceberg-aws-bundle-1.12.0.jar ]; then
  curl -fsSL -o /flink-lib/iceberg-aws-bundle-1.12.0.jar \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar
fi
if [ ! -f /flink-lib/hadoop-apache-3.3.5-2.jar ]; then
  curl -fsSL -o /flink-lib/hadoop-apache-3.3.5-2.jar \
    https://repo1.maven.org/maven2/io/trino/hadoop/hadoop-apache/3.3.5-2/hadoop-apache-3.3.5-2.jar
fi
if [ ! -f /flink-lib/postgresql-42.7.4.jar ]; then
  curl -fsSL -o /flink-lib/postgresql-42.7.4.jar \
    https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar
fi
# PyFlink Agents jobs register their own thin JARs from the flink-agents
# package. The fat dist JAR must stay out of lib: it shadows Fluss catalog
# classes and fails with NoSuchFieldError TABLE_DATALAKE_DATABASE_NAME.
echo 'flink lib ready'
