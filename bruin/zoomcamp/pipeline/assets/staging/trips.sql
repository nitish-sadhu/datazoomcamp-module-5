/* @bruin

name: staging.trips
type: duckdb.sql

depends:
  - ingestion.trips
  - ingestion.payment_lookup

# Explicit column schema so Bruin creates the table with all 5 columns.
columns:
  - name: pickup_datetime
    type: timestamp
    description: "When the meter was engaged"
  - name: dropoff_datetime
    type: timestamp
    description: "When the meter was disengaged"
  - name: taxi_type
    type: string
    description: "Yellow or green taxi"
  - name: payment_type
    type: integer
    description: "Payment method code"
  - name: payment_type_name
    type: string
    description: "Human-readable payment type from lookup"

# Choose time-based incremental processing - reprocess only the requested window.
materialization:
  type: table
  strategy: time_interval
  incremental_key: pickup_datetime
  time_granularity: timestamp

# Custom check validating staging invariant (table not empty).
# Docs: https://getbruin.com/docs/bruin/quality/custom
custom_checks:
  - name: row_count_check
    description: checks if the staging.trips table is not empty
    query: |
      SELECT COUNT(*) > 0  FROM staging.trips
    value: 1

@bruin */

-- Staging query: clean, deduplicate, and enrich trips with payment lookup.
--
-- Purpose:
-- - Clean and normalize schema from ingestion
-- - Deduplicate records (ingestion uses append strategy)
-- - Enrich with payment_lookup (payment_type_name)
-- - Filter invalid rows (null pickup, dropoff before pickup)
--
-- time_interval: Bruin DELETES rows in the window, then INSERTS this query's result.
-- Filtering by start/end ensures only the run's window is inserted (avoids duplicates).

WITH ranked AS (
  SELECT
    t.pickup_datetime,
    t.dropoff_datetime,
    t.taxi_type,
    t.payment_type,
    pl.payment_type_name,
    ROW_NUMBER() OVER (
      PARTITION BY t.pickup_datetime, t.dropoff_datetime, t.taxi_type, t.payment_type
      ORDER BY t.pickup_datetime
    ) AS rn
  FROM ingestion.trips t
  LEFT JOIN ingestion.payment_lookup pl ON t.payment_type = pl.payment_type_id
  WHERE t.pickup_datetime >= '{{ start_datetime }}'
    AND t.pickup_datetime < '{{ end_datetime }}'
    AND t.pickup_datetime IS NOT NULL
    AND t.dropoff_datetime IS NOT NULL
    AND t.dropoff_datetime >= t.pickup_datetime
)
SELECT
  pickup_datetime,
  dropoff_datetime,
  taxi_type,
  payment_type,
  payment_type_name
FROM ranked
WHERE rn = 1
