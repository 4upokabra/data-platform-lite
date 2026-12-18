"""Collects the evidence of a pipeline run from ClickHouse into results/*.md."""

from pathlib import Path

from platform_lite.clickhouse import client
from platform_lite.settings import get_settings

OUT = Path("/opt/airflow/data/results")


def table(ch, sql: str) -> str:  # type: ignore[no-untyped-def]
    result = ch.query(sql)
    head = "| " + " | ".join(result.column_names) + " |"
    sep = "|" + "---|" * len(result.column_names)
    body = ["| " + " | ".join(str(v) for v in row) + " |" for row in result.result_rows]
    return "\n".join([head, sep, *body])


def main() -> None:
    ch = client(get_settings())
    OUT.mkdir(parents=True, exist_ok=True)
    sections = {
        "Layers by month": """
            SELECT r.month AS month, r.rows AS raw_rows, s.rows AS stg_rows,
                   round(100 * (1 - s.rows / r.rows), 2) AS dropped_pct, m.trips AS mart_trips
            FROM (SELECT source_month AS month, count() AS rows FROM raw.trips GROUP BY month) r
            JOIN (SELECT source_month AS month, count() AS rows FROM stg.trips GROUP BY month) s USING month
            JOIN (SELECT source_month AS month, sum(trips) AS trips FROM marts.daily_zone
                  GROUP BY month) m USING month
            ORDER BY month""",
        "Task durations (median, s)": """
            SELECT task_id, count() AS runs, round(median(duration_s), 1) AS median_s,
                   round(max(duration_s), 1) AS max_s, sum(rows) AS rows
            FROM meta.task_runs GROUP BY task_id ORDER BY task_id""",
        "Quality checks": """
            SELECT table_name, check_name, countIf(passed) AS passed_runs, countIf(NOT passed) AS failed_runs,
                   anyLast(observed) AS last_observed
            FROM meta.quality_results GROUP BY table_name, check_name ORDER BY table_name, check_name""",
        "Busiest pickup zones, January 2024": """
            SELECT zone, borough, sum(trips) AS trips, round(sum(revenue)) AS revenue,
                   round(avg(tip_share), 3) AS tip_share
            FROM marts.daily_zone WHERE source_month = '2024-01-01'
            GROUP BY zone, borough ORDER BY trips DESC LIMIT 5""",
    }
    text = "\n\n".join(f"### {title}\n\n{table(ch, sql)}" for title, sql in sections.items())
    (OUT / "report.md").write_text(text + "\n", encoding="utf-8")
    print(text)


if __name__ == "__main__":
    main()
