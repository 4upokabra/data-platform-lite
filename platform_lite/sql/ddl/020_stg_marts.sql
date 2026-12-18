-- Staging: typed, cleaned, deduplicated trips of the month.
CREATE TABLE IF NOT EXISTS stg.trips
(
    trip_key        UInt64,
    vendor_id       UInt8,
    pickup_at       DateTime,
    dropoff_at      DateTime,
    pickup_date     Date,
    duration_min    Float32,
    passenger_count UInt8,
    trip_distance   Float32,
    pu_location_id  UInt16,
    do_location_id  UInt16,
    payment_type    UInt8,
    fare_amount     Decimal(10, 2),
    tip_amount      Decimal(10, 2),
    total_amount    Decimal(10, 2),
    source_month    Date
)
ENGINE = MergeTree
PARTITION BY source_month
ORDER BY (pu_location_id, pickup_at);

-- Marts. Each has a __staging twin with the same structure: a month is built
-- there, checked, and only then swapped in with REPLACE PARTITION
-- (write - audit - publish). Readers never see a half-built or failed month.
CREATE TABLE IF NOT EXISTS marts.daily_zone
(
    day            Date,
    zone_id        UInt16,
    borough        LowCardinality(String),
    zone           String,
    trips          UInt64,
    revenue        Decimal(18, 2),
    avg_distance   Float64,
    avg_duration   Float64,
    tip_share      Float64,   -- tips / fares, card payments only
    source_month   Date
)
ENGINE = MergeTree
PARTITION BY source_month
ORDER BY (zone_id, day);

CREATE TABLE IF NOT EXISTS marts.daily_zone__staging AS marts.daily_zone;

CREATE TABLE IF NOT EXISTS marts.hourly_demand
(
    source_month  Date,
    borough       LowCardinality(String),
    weekday       UInt8,      -- 1 = Monday
    hour          UInt8,
    trips         UInt64,
    avg_total     Float64
)
ENGINE = MergeTree
PARTITION BY source_month
ORDER BY (borough, weekday, hour);

CREATE TABLE IF NOT EXISTS marts.hourly_demand__staging AS marts.hourly_demand;
