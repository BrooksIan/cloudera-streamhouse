-- Add 6.7 ticket, correlation, and vision columns to live PK tables.
-- Each ALTER is submitted on its own so a column that already exists
-- does not abort the rest of the migration.
CREATE CATALOG fluss WITH (
  'type' = 'fluss',
  'bootstrap.servers' = 'fluss-coordinator:9123'
);
