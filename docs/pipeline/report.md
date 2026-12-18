### Layers by month

| month | raw_rows | stg_rows | dropped_pct | mart_trips |
|---|---|---|---|---|
| 2024-01-01 | 2964624 | 2869027 | 3.22 | 2869027 |
| 2024-02-01 | 3007526 | 2900844 | 3.55 | 2900844 |
| 2024-03-01 | 3582628 | 3439439 | 4.0 | 3439439 |

### Task durations (median, s)

| task_id | runs | median_s | max_s | rows |
|---|---|---|---|---|
| build_staging | 4 | 1.1 | 1.3 | 12078337 |
| load_raw | 4 | 1.1 | 1.3 | 12519402 |
| publish_daily_zone | 4 | 0.1 | 0.2 | 27198 |
| publish_hourly_demand | 4 | 0.1 | 0.1 | 4344 |
| sync_zones | 2 | 0.0 | 0.0 | 272 |

### Quality checks

| table_name | check_name | passed_runs | failed_runs | last_observed |
|---|---|---|---|---|
| marts.daily_zone__staging | not empty | 4 | 0 | 7098 |
| marts.daily_zone__staging | one row per day and zone | 4 | 0 | 0 |
| marts.daily_zone__staging | revenue not negative | 4 | 0 | 0 |
| marts.daily_zone__staging | tip share is a share | 1 | 3 | 2 |
| marts.daily_zone__staging | trips add up to staging | 4 | 0 | 3439439 vs 3439439 |
| marts.hourly_demand__staging | hours are 0-23 | 4 | 0 | 0 |
| marts.hourly_demand__staging | one row per borough, weekday and hour | 4 | 0 | 0 |
| marts.hourly_demand__staging | trips add up to staging | 4 | 0 | 3439439 vs 3439439 |
| raw.zones FINAL | borough is filled | 2 | 0 | 0 |
| raw.zones FINAL | full zone directory | 2 | 0 | 265 |
| raw.zones FINAL | one row per zone | 2 | 0 | 0 |
| stg.trips | amounts are not negative | 5 | 0 | 0 |
| stg.trips | distance 0-200 miles | 5 | 0 | 0 |
| stg.trips | enough rows for a month | 5 | 0 | 1943290 |
| stg.trips | every day of the month has trips | 4 | 1 | 19 |
| stg.trips | payment type is a known code | 5 | 0 | 0 |
| stg.trips | pickup zone exists in the zone directory | 5 | 0 | 0 |
| stg.trips | required fields are filled | 5 | 0 | 0 |
| stg.trips | schema | 5 | 0 | ok |
| stg.trips | trip_key is unique | 5 | 0 | 0 |

### Busiest pickup zones, January 2024

| zone | borough | trips | revenue | tip_share |
|---|---|---|---|---|
| Midtown Center | Manhattan | 140113 | 3356373.00 | 0.242 |
| Upper East Side South | Manhattan | 140090 | 2771295.00 | 0.252 |
| JFK Airport | Queens | 138465 | 11195738.00 | 0.188 |
| Upper East Side North | Manhattan | 133936 | 2713376.00 | 0.246 |
| Midtown East | Manhattan | 104323 | 2433773.00 | 0.242 |
