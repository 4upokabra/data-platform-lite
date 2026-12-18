-- Raw layer: the source as is, plus where and when it came from.

-- NYC TLC yellow taxi trips, one partition per monthly file. Reloading a month
-- drops its partition first, so a rerun or a backfill never duplicates rows.
CREATE TABLE IF NOT EXISTS raw.trips
(
    vendor_id        UInt8,
    pickup_at        DateTime,
    dropoff_at       DateTime,
    passenger_count  Nullable(UInt8),
    trip_distance    Float32,
    pu_location_id   UInt16,
    do_location_id   UInt16,
    payment_type     UInt8,
    fare_amount      Decimal(10, 2),
    tip_amount       Decimal(10, 2),
    total_amount     Decimal(10, 2),
    source_month     Date,
    loaded_at        DateTime DEFAULT now()
)
ENGINE = MergeTree
PARTITION BY source_month
ORDER BY (pu_location_id, pickup_at);

-- Zones from the operational Postgres, loaded incrementally by updated_at.
-- ReplacingMergeTree keeps the latest version of a row per location_id, so
-- loading the same change twice is harmless.
CREATE TABLE IF NOT EXISTS raw.zones
(
    location_id  UInt16,
    borough      LowCardinality(String),
    zone         String,
    service_zone LowCardinality(String),
    updated_at   DateTime64(6, 'UTC'),  -- microseconds, like Postgres timestamptz
    loaded_at    DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY location_id;
