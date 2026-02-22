/* @bruin

name: reports.trips_report
type: duckdb.sql

depends:
  - staging.trips

# Report columns aggregated by date, taxi_type, and payment_type.
columns:
  - name: trip_date
    type: DATE
    description: "Date of the trip (extracted from pickup_datetime)"
    primary_key: true
  - name: taxi_type
    type: string
    description: "Yellow or green taxi"
    primary_key: true
  - name: payment_type_name
    type: string
    description: "Human-readable payment type"
    primary_key: true
  - name: trip_count
    type: BIGINT
    description: "Number of trips"
    checks:
      - name: non_negative

# Use time_interval strategy for consistency with staging layer.
materialization:
  type: table
  strategy: time_interval
  incremental_key: trip_date
  time_granularity: date

@bruin */

-- Report query: Aggregate trips by date, taxi_type, and payment_type.
--
-- Purpose:
-- - Aggregate staging data for dashboards and analytics
-- - Group by date (day), taxi_type, and payment_type_name
-- - Calculate trip counts per group
--
-- time_interval: Bruin DELETES rows in the date window, then INSERTS this query's result.
-- Filtering by start/end ensures only the run's window is inserted.

SELECT
  DATE(pickup_datetime) AS trip_date,
  taxi_type,
  payment_type_name,
  COUNT(*) AS trip_count
FROM staging.trips
WHERE pickup_datetime >= '{{ start_datetime }}'
  AND pickup_datetime < '{{ end_datetime }}'
GROUP BY
  DATE(pickup_datetime),
  taxi_type,
  payment_type_name
ORDER BY
  trip_date DESC,
  taxi_type,
  payment_type_name
