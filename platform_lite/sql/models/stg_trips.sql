-- Staging trips of one month: typed, cleaned, deduplicated.
-- Rules come from looking at the raw files: they contain trips from other
-- months and years, zero or negative distances and amounts, dropoff before
-- pickup and exact duplicate rows.
INSERT INTO stg.trips
SELECT
    cityHash64(vendor_id, pickup_at, dropoff_at, pu_location_id, do_location_id, total_amount) AS trip_key,
    vendor_id,
    pickup_at,
    dropoff_at,
    toDate(pickup_at)                                AS pickup_date,
    dateDiff('second', pickup_at, dropoff_at) / 60   AS duration_min,
    coalesce(passenger_count, 0)                     AS passenger_count,
    trip_distance,
    pu_location_id,
    do_location_id,
    payment_type,
    fare_amount,
    tip_amount,
    total_amount,
    source_month
FROM raw.trips
WHERE source_month = {month:Date}
  AND toStartOfMonth(pickup_at) = {month:Date}
  AND dropoff_at > pickup_at
  AND dateDiff('hour', pickup_at, dropoff_at) < 24
  AND trip_distance > 0 AND trip_distance < 200
  AND fare_amount >= 0 AND total_amount >= 0
LIMIT 1 BY trip_key
