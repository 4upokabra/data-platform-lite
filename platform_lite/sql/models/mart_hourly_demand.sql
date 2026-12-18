-- Demand profile of the month: weekday x hour per borough.
INSERT INTO marts.hourly_demand__staging
SELECT
    {month:Date}                    AS source_month,
    z.borough                       AS borough,
    toDayOfWeek(t.pickup_at)        AS weekday,
    toHour(t.pickup_at)             AS hour,
    count()                         AS trips,
    avg(toFloat64(t.total_amount))  AS avg_total
FROM stg.trips AS t
LEFT JOIN (SELECT location_id, borough FROM raw.zones FINAL) AS z
    ON z.location_id = t.pu_location_id
WHERE t.source_month = {month:Date}
GROUP BY borough, weekday, hour
