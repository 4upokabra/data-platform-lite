-- Daily totals per pickup zone. Zone names come from the operational
-- database (raw.zones, latest version of each row via FINAL).
INSERT INTO marts.daily_zone__staging
SELECT
    t.pickup_date                                    AS day,
    t.pu_location_id                                 AS zone_id,
    z.borough,
    z.zone,
    count()                                          AS trips,
    sum(t.total_amount)                              AS revenue,
    avg(t.trip_distance)                             AS avg_distance,
    avg(t.duration_min)                              AS avg_duration,
    -- tips are only recorded for card payments (payment_type = 1)
    ifNull(toFloat64(sumIf(t.tip_amount, t.payment_type = 1))
           / nullIf(toFloat64(sumIf(t.fare_amount, t.payment_type = 1)), 0), 0) AS tip_share,
    {month:Date}                                     AS source_month
FROM stg.trips AS t
LEFT JOIN (SELECT location_id, borough, zone FROM raw.zones FINAL) AS z
    ON z.location_id = t.pu_location_id
WHERE t.source_month = {month:Date}
GROUP BY day, zone_id, z.borough, z.zone
