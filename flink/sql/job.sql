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

-- Latest observation per camera = current state. All four sinks run as ONE
-- statement-set job: separate INSERTs would submit per-sink jobs and exhaust
-- the task slots.
---------------------------------------------------------------------------
-- Multi-domain fusion: road disruptions, weather and the air-quality index
-- each get a current-state sink of their own. Same pattern as camera_state —
-- upsert-kafka compacted topics the BFF and the correlation agent read.
-- ---------------------------------------------------------------------------

CREATE TABLE disruptions (
  disruption_id STRING,
  road STRING,
  category STRING,
  subcategory STRING,
  severity STRING,
  lat DOUBLE,
  lon DOUBLE,
  start_ts STRING,
  end_ts STRING,
  comments STRING,
  active BOOLEAN,
  has_closures BOOLEAN,
  level_of_interest STRING,
  is_provisional BOOLEAN,
  url STRING,
  ingested_at TIMESTAMP_LTZ(3),
  PRIMARY KEY (disruption_id) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'city_disruption_state',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'value.format' = 'json',
  'value.fields-include' = 'EXCEPT_KEY'
);

CREATE TABLE disruptions_source (
  disruption_id STRING,
  road STRING,
  category STRING,
  subcategory STRING,
  severity STRING,
  lat DOUBLE,
  lon DOUBLE,
  start_ts STRING,
  end_ts STRING,
  comments STRING,
  active BOOLEAN,
  has_closures BOOLEAN,
  level_of_interest STRING,
  is_provisional BOOLEAN,
  url STRING,
  ingested_at TIMESTAMP_LTZ(3)
) WITH (
  'connector' = 'kafka',
  'topic' = 'city.disruptions',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-current-state-disruptions',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601',
  'json.ignore-parse-errors' = 'true'
);

CREATE TABLE weather_state (
  location STRING,
  temperature_c DOUBLE,
  precipitation_mm DOUBLE,
  wind_kph DOUBLE,
  observed_at STRING,
  PRIMARY KEY (location) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'city_weather_state',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'value.format' = 'json',
  'value.fields-include' = 'EXCEPT_KEY'
);

CREATE TABLE weather_source (
  location STRING,
  temperature_c DOUBLE,
  precipitation_mm DOUBLE,
  wind_kph DOUBLE,
  observed_at STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'city.weather',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-current-state-weather',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true'
);

CREATE TABLE air_state (
  location STRING,
  forecast_band STRING,
  forecast_summary STRING,
  updated_at STRING,
  PRIMARY KEY (location) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'city_air_state',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'value.format' = 'json',
  'value.fields-include' = 'EXCEPT_KEY'
);

CREATE TABLE air_source (
  location STRING,
  forecast_band STRING,
  forecast_summary STRING,
  updated_at STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'city.air',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-current-state-air',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true'
);

-- Citizen-mobility domains: cycle-hire dock occupancy and transit line status.
CREATE TABLE bike_docks_state (
  dock_id STRING,
  common_name STRING,
  lat DOUBLE,
  lon DOUBLE,
  bikes BIGINT,
  empty_docks BIGINT,
  total_docks BIGINT,
  installed BOOLEAN,
  ingested_at TIMESTAMP_LTZ(3),
  PRIMARY KEY (dock_id) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'city_bike_state',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'value.format' = 'json',
  'value.fields-include' = 'EXCEPT_KEY'
);

CREATE TABLE bike_docks_source (
  dock_id STRING,
  common_name STRING,
  lat DOUBLE,
  lon DOUBLE,
  bikes BIGINT,
  empty_docks BIGINT,
  total_docks BIGINT,
  installed BOOLEAN,
  ingested_at TIMESTAMP_LTZ(3)
) WITH (
  'connector' = 'kafka',
  'topic' = 'city.bikes',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-current-state-bikes',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601',
  'json.ignore-parse-errors' = 'true'
);

CREATE TABLE transit_state (
  line_id STRING,
  line_name STRING,
  mode STRING,
  status STRING,
  reason STRING,
  disrupted BOOLEAN,
  ingested_at TIMESTAMP_LTZ(3),
  PRIMARY KEY (line_id) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'city_transit_state',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'value.format' = 'json',
  'value.fields-include' = 'EXCEPT_KEY'
);

CREATE TABLE transit_source (
  line_id STRING,
  line_name STRING,
  mode STRING,
  status STRING,
  reason STRING,
  disrupted BOOLEAN,
  ingested_at TIMESTAMP_LTZ(3)
) WITH (
  'connector' = 'kafka',
  'topic' = 'city.transit',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-current-state-transit',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601',
  'json.ignore-parse-errors' = 'true'
);



-- Current-state sinks: all four run as ONE statement-set job;
BEGIN STATEMENT SET;

INSERT INTO camera_state
SELECT camera_id, common_name, lat, lon, available, `view`, image_url, video_url, capture_ts, ingested_at
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY camera_id ORDER BY ingested_at DESC) AS rn
  FROM observations
)
WHERE rn = 1;

INSERT INTO disruptions
SELECT disruption_id, road, category, subcategory, severity, lat, lon,
       start_ts, end_ts, comments, active,
       has_closures, level_of_interest, is_provisional, url, ingested_at
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY disruption_id ORDER BY ingested_at DESC) AS rn
  FROM disruptions_source
)
WHERE rn = 1;

INSERT INTO weather_state
SELECT location, temperature_c, precipitation_mm, wind_kph, observed_at
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY location ORDER BY observed_at DESC) AS rn
  FROM weather_source
)
WHERE rn = 1;

INSERT INTO air_state
SELECT location, forecast_band, forecast_summary, updated_at
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY location ORDER BY updated_at DESC) AS rn
  FROM air_source
)
WHERE rn = 1;

INSERT INTO bike_docks_state
SELECT dock_id, common_name, lat, lon, bikes, empty_docks, total_docks, installed, ingested_at
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY dock_id ORDER BY ingested_at DESC) AS rn
  FROM bike_docks_source
)
WHERE rn = 1;

INSERT INTO transit_state
SELECT line_id, line_name, mode, status, reason, disrupted, ingested_at
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY line_id ORDER BY ingested_at DESC) AS rn
  FROM transit_source
)
WHERE rn = 1;

END;
