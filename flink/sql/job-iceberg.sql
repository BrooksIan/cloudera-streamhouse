-- Streamhouse Phase 3: append Kafka history into Iceberg day partitions.
--
-- Fluss remains the operational current-state store. This job only consumes
-- the raw streams and lands queryable history on MinIO. A just-started demo
-- has no real yesterday, so submit-iceberg.sh seeds yesterday's corridor
-- verdicts before this streaming job starts.
-- Iceberg streaming sinks commit on checkpoint; SQL client jobs do not
-- inherit the JobManager interval, so enable it here. 60s keeps snapshot
-- metadata from growing as fast as the cluster-wide 10s interval.
SET 'execution.checkpointing.interval' = '60s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';

CREATE CATALOG iceberg WITH (
  'type' = 'iceberg',
  'catalog-impl' = 'org.apache.iceberg.jdbc.JdbcCatalog',
  'uri' = 'jdbc:postgresql://iceberg-catalog:5432/iceberg',
  'jdbc.user' = 'iceberg',
  'jdbc.password' = 'iceberg',
  'warehouse' = 's3://iceberg/warehouse',
  'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
  's3.endpoint' = 'http://minio:9000',
  's3.path-style-access' = 'true',
  's3.access-key-id' = 'minioadmin',
  's3.secret-access-key' = 'minioadmin',
  'client.region' = 'us-east-1'
);

CREATE TABLE observations (
  camera_id STRING,
  common_name STRING,
  lat DOUBLE,
  lon DOUBLE,
  available BOOLEAN,
  `view` STRING,
  image_url STRING,
  video_url STRING,
  capture_ts TIMESTAMP_LTZ(3),
  ingested_at TIMESTAMP_LTZ(3)
) WITH (
  'connector' = 'kafka',
  'topic' = 'jamcam.observations',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-iceberg-observations',
  'properties.auto.offset.reset' = 'earliest',
  'scan.startup.mode' = 'group-offsets',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601',
  'json.ignore-parse-errors' = 'true'
);

CREATE TABLE agent_actions (
  action_id STRING,
  camera_id STRING,
  common_name STRING,
  kind STRING,
  evidence STRING,
  recommendation STRING,
  status STRING,
  updated_ts STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'agent.actions',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-iceberg-corridor',
  'properties.auto.offset.reset' = 'earliest',
  'scan.startup.mode' = 'group-offsets',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true'
);

CREATE TABLE agent_audit (
  action_id STRING,
  camera_id STRING,
  decision STRING,
  actor STRING,
  outcome STRING,
  updated_ts STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'agent.audit',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-iceberg-audit',
  'properties.auto.offset.reset' = 'earliest',
  'scan.startup.mode' = 'group-offsets',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true'
);

BEGIN STATEMENT SET;

INSERT INTO iceberg.history.iceberg_camera_observations
SELECT camera_id, common_name, lat, lon, available, `view`, image_url, video_url,
       capture_ts, ingested_at,
       DATE_FORMAT(ingested_at, 'yyyy-MM-dd') AS dt
FROM observations;

INSERT INTO iceberg.history.iceberg_corridor_history
SELECT camera_id AS appliance_id, kind AS verdict, evidence, updated_ts,
       SUBSTRING(updated_ts, 1, 10) AS dt
FROM agent_actions
WHERE kind IN ('corridor-blocked', 'corridor-degraded', 'arrival-confirmed');

INSERT INTO iceberg.history.iceberg_agent_audit
SELECT action_id, camera_id, decision, actor, outcome, updated_ts,
       SUBSTRING(updated_ts, 1, 10) AS dt
FROM agent_audit;

END;
