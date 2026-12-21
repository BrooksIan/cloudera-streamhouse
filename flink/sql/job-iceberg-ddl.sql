-- Phase 3 Iceberg history tables. Day partitions, 7-day snapshot retention.
-- Iceberg consumes Kafka; it never serves the live console.

SET 'sql-client.execution.result-mode' = 'tableau';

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

CREATE DATABASE IF NOT EXISTS iceberg.history;

CREATE TABLE IF NOT EXISTS iceberg.history.iceberg_camera_observations (
  camera_id STRING,
  common_name STRING,
  lat DOUBLE,
  lon DOUBLE,
  available BOOLEAN,
  `view` STRING,
  image_url STRING,
  video_url STRING,
  capture_ts TIMESTAMP_LTZ(3),
  ingested_at TIMESTAMP_LTZ(3),
  dt STRING
) PARTITIONED BY (dt) WITH (
  'format-version' = '2',
  'write.format.default' = 'parquet',
  'history.expire.max-snapshot-age-ms' = '604800000',
  'history.expire.min-snapshots-to-keep' = '1'
);

CREATE TABLE IF NOT EXISTS iceberg.history.iceberg_corridor_history (
  appliance_id STRING,
  verdict STRING,
  evidence STRING,
  updated_ts STRING,
  dt STRING
) PARTITIONED BY (dt) WITH (
  'format-version' = '2',
  'write.format.default' = 'parquet',
  'history.expire.max-snapshot-age-ms' = '604800000',
  'history.expire.min-snapshots-to-keep' = '1'
);

CREATE TABLE IF NOT EXISTS iceberg.history.iceberg_agent_audit (
  action_id STRING,
  camera_id STRING,
  decision STRING,
  actor STRING,
  outcome STRING,
  updated_ts STRING,
  dt STRING
) PARTITIONED BY (dt) WITH (
  'format-version' = '2',
  'write.format.default' = 'parquet',
  'history.expire.max-snapshot-age-ms' = '604800000',
  'history.expire.min-snapshots-to-keep' = '1'
);
