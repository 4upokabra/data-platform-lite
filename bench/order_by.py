"""Same data, three sort keys: rows read and time of typical queries.

    python bench/order_by.py > results/order_by.md   (inside the cli container)

ORDER BY in MergeTree is a sparse primary index: one mark per 8192 rows. A
query that filters by the key's first columns reads only the granules that
can match; a filter on anything else reads the whole table.
"""

import statistics
import uuid

from platform_lite.clickhouse import client, scalar
from platform_lite.settings import get_settings

LAYOUTS = {
    "no_key": "tuple()",
    "by_time": "(pickup_at)",
    "by_zone_time": "(pu_location_id, pickup_at)",  # what raw.trips and stg.trips use
}

QUERIES = {
    "one zone, one week": (
        "SELECT count(), sum(total_amount) FROM {t} WHERE pu_location_id = 132 "
        "AND pickup_at >= '2024-01-08' AND pickup_at < '2024-01-15'"
    ),
    "one zone, by day": (
        "SELECT toDate(pickup_at) d, count() FROM {t} WHERE pu_location_id = 161 GROUP BY d ORDER BY d"
    ),
    "all zones, one hour": (
        "SELECT pu_location_id, count() FROM {t} "
        "WHERE pickup_at >= '2024-01-17 08:00:00' AND pickup_at < '2024-01-17 09:00:00' "
        "GROUP BY pu_location_id"
    ),
}
RUNS = 5


def main() -> None:
    ch = client(get_settings())
    ch.command("CREATE DATABASE IF NOT EXISTS bench")
    for name, key in LAYOUTS.items():
        ch.command(f"DROP TABLE IF EXISTS bench.{name}")
        ch.command(f"CREATE TABLE bench.{name} ENGINE = MergeTree ORDER BY {key} AS SELECT * FROM stg.trips")
        ch.command(f"OPTIMIZE TABLE bench.{name} FINAL")
    total = scalar(ch, "SELECT count() FROM bench.no_key")

    tag = uuid.uuid4().hex[:8]
    for query_name, sql in QUERIES.items():
        for layout in LAYOUTS:
            for i in range(RUNS):
                ch.query(
                    sql.format(t=f"bench.{layout}"),
                    settings={"use_query_cache": 0, "log_comment": f"{tag}|{query_name}|{layout}|{i}"},
                )
    ch.command("SYSTEM FLUSH LOGS")
    rows = ch.query(
        "SELECT log_comment, read_rows, query_duration_ms FROM system.query_log "
        "WHERE type = 'QueryFinish' AND startsWith(log_comment, {tag:String})",
        parameters={"tag": tag + "|"},
    ).result_rows
    stats: dict[tuple[str, str], dict[str, list[int]]] = {}
    for comment, read_rows, ms in rows:
        _, query_name, layout, run = comment.split("|")
        entry = stats.setdefault((query_name, layout), {"rows": [], "ms": []})
        if run != "0":  # the first run warms the page cache
            entry["rows"].append(read_rows)
            entry["ms"].append(ms)

    print(f"Table: {total:,} rows (stg.trips). Median of {RUNS - 1} warm runs.\n")
    print("| Query | ORDER BY | Rows read | Share | Time, ms |")
    print("|---|---|---|---|---|")
    for query_name in QUERIES:
        for layout, key in LAYOUTS.items():
            s = stats[(query_name, layout)]
            read = statistics.median(s["rows"])
            ms = statistics.median(s["ms"])
            print(f"| {query_name} | `{key}` | {read:,.0f} | {read / total:.1%} | {ms:.0f} |")


if __name__ == "__main__":
    main()
