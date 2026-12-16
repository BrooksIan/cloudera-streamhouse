-- Streamhouse Phase 1 Flink job: JamCam observations -> current state.
--
-- Reads the raw observation stream (Kafka `jamcam.observations`, JSON, keyed by
-- camera_id) and maintains the per-camera current state on the compacted Kafka
-- topic `camera_state`. In the Cloudera deployment the sink is the Fluss/HBase
-- current-state store and a parallel Iceberg append for history; the compacted
-- topic keeps Phase 1 runnable anywhere Flink runs.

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
  ingested_at TIMESTAMP_LTZ(3),
  WATERMARK FOR ingested_at AS ingested_at - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'jamcam.observations',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-current-state',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601',
  'json.ignore-parse-errors' = 'true'
);

CREATE TABLE camera_state (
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
  PRIMARY KEY (camera_id) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'camera_state',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'value.format' = 'json',
  'value.fields-include' = 'EXCEPT_KEY'
);

-- Latest observation per camera = current state.
INSERT INTO camera_state
SELECT camera_id, common_name, lat, lon, available, `view`, image_url, video_url, capture_ts, ingested_at
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY camera_id ORDER BY ingested_at DESC) AS rn
  FROM observations
)
WHERE rn = 1;
