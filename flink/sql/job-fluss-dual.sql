-- Streamhouse Phase 2 dual-write rollback for 6.5.
--
-- Same Kafka sinks as job.sql, plus upserts into Fluss PK tables. Point
-- submit-job.sh at this file to restore compacted *_state topics while the
-- Fluss PK tables stay current.

CREATE CATALOG fluss WITH (
  'type' = 'fluss',
  'bootstrap.servers' = 'fluss-coordinator:9123'
);

CREATE DATABASE IF NOT EXISTS fluss.fluss;

CREATE TABLE IF NOT EXISTS fluss.fluss.fluss_camera_state (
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
  'table.log.ttl' = '1 d',
  'table.log.local-ttl' = '2 h',
  'bucket.num' = '4'
);

CREATE TABLE IF NOT EXISTS fluss.fluss.fluss_disruption_state (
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
  'table.log.ttl' = '1 d',
  'table.log.local-ttl' = '2 h',
  'bucket.num' = '2'
);

CREATE TABLE IF NOT EXISTS fluss.fluss.fluss_weather_state (
  location STRING,
  temperature_c DOUBLE,
  precipitation_mm DOUBLE,
  wind_kph DOUBLE,
  observed_at STRING,
  PRIMARY KEY (location) NOT ENFORCED
) WITH (
  'table.log.ttl' = '1 d',
  'table.log.local-ttl' = '2 h',
  'bucket.num' = '1'
);

CREATE TABLE IF NOT EXISTS fluss.fluss.fluss_air_state (
  location STRING,
  forecast_band STRING,
  forecast_summary STRING,
  updated_at STRING,
  PRIMARY KEY (location) NOT ENFORCED
) WITH (
  'table.log.ttl' = '1 d',
  'table.log.local-ttl' = '2 h',
  'bucket.num' = '1'
);

CREATE TABLE IF NOT EXISTS fluss.fluss.fluss_dock_state (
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
  'table.log.ttl' = '1 d',
  'table.log.local-ttl' = '2 h',
  'bucket.num' = '2'
);

CREATE TABLE IF NOT EXISTS fluss.fluss.fluss_transit_state (
  line_id STRING,
  line_name STRING,
  mode STRING,
  status STRING,
  reason STRING,
  disrupted BOOLEAN,
  ingested_at TIMESTAMP_LTZ(3),
  PRIMARY KEY (line_id) NOT ENFORCED
) WITH (
  'table.log.ttl' = '1 d',
  'table.log.local-ttl' = '2 h',
  'bucket.num' = '1'
);

CREATE TABLE IF NOT EXISTS fluss.fluss.fluss_appliance_state (
  appliance_id STRING,
  call_sign STRING,
  station STRING,
  lat DOUBLE,
  lon DOUBLE,
  bearing DOUBLE,
  speed_kph DOUBLE,
  status STRING,
  incident_id STRING,
  incident_type STRING,
  `timestamp` STRING,
  PRIMARY KEY (appliance_id) NOT ENFORCED
) WITH (
  'table.log.ttl' = '1 d',
  'table.log.local-ttl' = '2 h',
  'bucket.num' = '1'
);

CREATE TABLE IF NOT EXISTS fluss.fluss.fluss_incident_state (
  incident_id STRING,
  type STRING,
  address STRING,
  lat DOUBLE,
  lon DOUBLE,
  assigned STRING,
  status STRING,
  opened_at STRING,
  resolved_at STRING,
  PRIMARY KEY (incident_id) NOT ENFORCED
) WITH (
  'table.log.ttl' = '1 d',
  'table.log.local-ttl' = '2 h',
  'bucket.num' = '1'
);

CREATE TABLE IF NOT EXISTS fluss.fluss.fluss_bus_state (
  vehicle_id STRING,
  line_id STRING,
  destination STRING,
  stop_id STRING,
  stop_name STRING,
  lat DOUBLE,
  lon DOUBLE,
  bearing DOUBLE,
  time_to_station_s INT,
  `source` STRING,
  `timestamp` STRING,
  PRIMARY KEY (vehicle_id) NOT ENFORCED
) WITH (
  'table.log.ttl' = '1 d',
  'table.log.local-ttl' = '2 h',
  'bucket.num' = '4',
  'table.kv.ttl' = '5 min'
);

CREATE TABLE IF NOT EXISTS fluss.fluss.fluss_train_state (
  train_id STRING,
  line_id STRING,
  destination STRING,
  station_id STRING,
  station_name STRING,
  lat DOUBLE,
  lon DOUBLE,
  platform STRING,
  current_location STRING,
  time_to_station_s INT,
  `timestamp` STRING,
  PRIMARY KEY (train_id) NOT ENFORCED
) WITH (
  'table.log.ttl' = '1 d',
  'table.log.local-ttl' = '2 h',
  'bucket.num' = '1',
  'table.kv.ttl' = '5 min'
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

CREATE TABLE appliance_source (
  appliance_id STRING,
  call_sign STRING,
  station STRING,
  lat DOUBLE,
  lon DOUBLE,
  bearing DOUBLE,
  speed_kph DOUBLE,
  status STRING,
  incident_id STRING,
  incident_type STRING,
  `timestamp` STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'fleet.appliances',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-current-state-appliances',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true'
);

-- GPS topics are unbounded append logs (tens of millions of records). Latest
-- offset keeps SQL submit from replaying that history; Fluss PK tables keep
-- the last upsert across a SQL restart, and ingest ticks every 30 s.
CREATE TABLE bus_gps_source (
  vehicle_id STRING,
  line_id STRING,
  destination STRING,
  stop_id STRING,
  stop_name STRING,
  lat DOUBLE,
  lon DOUBLE,
  bearing DOUBLE,
  time_to_station_s INT,
  `source` STRING,
  `timestamp` STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'city.bus-gps',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-current-state-buses',
  'scan.startup.mode' = 'latest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true'
);

CREATE TABLE train_gps_source (
  train_id STRING,
  line_id STRING,
  destination STRING,
  station_id STRING,
  station_name STRING,
  lat DOUBLE,
  lon DOUBLE,
  platform STRING,
  current_location STRING,
  time_to_station_s INT,
  `timestamp` STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'city.train-gps',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-current-state-trains',
  'scan.startup.mode' = 'latest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true'
);

CREATE TABLE incident_source (
  incident_id STRING,
  type STRING,
  address STRING,
  lat DOUBLE,
  lon DOUBLE,
  assigned STRING,
  status STRING,
  opened_at STRING,
  resolved_at STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'city.incidents',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-current-state-incidents',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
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

INSERT INTO fluss.fluss.fluss_camera_state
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

INSERT INTO fluss.fluss.fluss_disruption_state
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

INSERT INTO fluss.fluss.fluss_weather_state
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

INSERT INTO fluss.fluss.fluss_air_state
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

INSERT INTO fluss.fluss.fluss_dock_state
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

INSERT INTO fluss.fluss.fluss_transit_state
SELECT line_id, line_name, mode, status, reason, disrupted, ingested_at
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY line_id ORDER BY ingested_at DESC) AS rn
  FROM transit_source
)
WHERE rn = 1;

INSERT INTO fluss.fluss.fluss_appliance_state
SELECT appliance_id, call_sign, station, lat, lon, bearing, speed_kph,
       status, incident_id, incident_type, `timestamp`
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY appliance_id ORDER BY `timestamp` DESC) AS rn
  FROM appliance_source
)
WHERE rn = 1;

INSERT INTO fluss.fluss.fluss_incident_state
SELECT incident_id, type, address, lat, lon, assigned, status, opened_at, resolved_at
FROM (
  SELECT *,
         ROW_NUMBER() OVER (
           PARTITION BY incident_id
           ORDER BY COALESCE(resolved_at, opened_at) DESC
         ) AS rn
  FROM incident_source
)
WHERE rn = 1;

-- Kafka keys GPS by vehicle/train id on one partition, so last write wins.
INSERT INTO fluss.fluss.fluss_bus_state
SELECT vehicle_id, line_id, destination, stop_id, stop_name, lat, lon,
       bearing, time_to_station_s, `source`, `timestamp`
FROM bus_gps_source;

INSERT INTO fluss.fluss.fluss_train_state
SELECT train_id, line_id, destination, station_id, station_name, lat, lon,
       platform, current_location, time_to_station_s, `timestamp`
FROM train_gps_source;

END;
