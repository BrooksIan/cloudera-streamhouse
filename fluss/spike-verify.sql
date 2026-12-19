-- Phase 0 verify: point lookup on the PK table. Batch mode so the scan is
-- bounded and the sql-client exits after printing the result.

SET 'execution.runtime-mode' = 'batch';
-- non-interactive (-f) sql-client only supports TABLEAU for SELECTs
SET 'sql-client.execution.result-mode' = 'TABLEAU';

CREATE CATALOG fluss WITH (
  'type' = 'fluss',
  'bootstrap.servers' = 'fluss-coordinator:9123'
);

USE CATALOG fluss;
SELECT camera_id, common_name, updated_ts
FROM spike.spike_pk
WHERE camera_id = 'CAM-1';
