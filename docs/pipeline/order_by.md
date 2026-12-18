Table: 9,209,310 rows (stg.trips). Median of 4 warm runs.

| Query | ORDER BY | Rows read | Share | Time, ms |
|---|---|---|---|---|
| one zone, one week | `tuple()` | 9,209,310 | 100.0% | 3 |
| one zone, one week | `(pickup_at)` | 663,552 | 7.2% | 4 |
| one zone, one week | `(pu_location_id, pickup_at)` | 40,960 | 0.4% | 1 |
| one zone, by day | `tuple()` | 9,209,310 | 100.0% | 3 |
| one zone, by day | `(pickup_at)` | 9,209,310 | 100.0% | 14 |
| one zone, by day | `(pu_location_id, pickup_at)` | 450,560 | 4.9% | 2 |
| all zones, one hour | `tuple()` | 9,209,310 | 100.0% | 5 |
| all zones, one hour | `(pickup_at)` | 8,192 | 0.1% | 1 |
| all zones, one hour | `(pu_location_id, pickup_at)` | 1,099,195 | 11.9% | 2 |
