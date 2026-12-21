-- Phase 0 decision gate: Fluss primary-key round-trip on the shared cluster.
-- Creates a scratch PK table, writes two upserts for the same key, then the
-- verify script point-looks the key up. Batch mode keeps both statements
-- bounded so the sql-client exits instead of streaming forever.
--
-- Flink 2.3 keeps the first row when one INSERT ... VALUES statement carries
-- duplicate primary keys, so the two CAM-1 writes are separate statements.
-- Sequential inserts still prove last-wins on the Fluss PK table.

SET 'execution.runtime-mode' = 'batch';
SET 'execution.checkpointing.interval' = '3s';

CREATE CATALOG fluss WITH (
  'type' = 'fluss',
  'bootstrap.servers' = 'fluss-coordinator:9123'
);

USE CATALOG fluss;
CREATE DATABASE IF NOT EXISTS spike;
DROP TABLE IF EXISTS spike.spike_pk;
CREATE TABLE spike.spike_pk (
  camera_id STRING,
  common_name STRING,
  updated_ts TIMESTAMP_LTZ(3),
  PRIMARY KEY (camera_id) NOT ENFORCED
);

INSERT INTO spike.spike_pk
VALUES ('CAM-1', 'first write', CAST('2026-12-18 10:00:00' AS TIMESTAMP_LTZ(3)));

INSERT INTO spike.spike_pk
VALUES ('CAM-1', 'second write', CAST('2026-12-18 10:00:01' AS TIMESTAMP_LTZ(3)));

INSERT INTO spike.spike_pk
VALUES ('CAM-2', 'only write', CAST('2026-12-18 10:00:02' AS TIMESTAMP_LTZ(3)));
