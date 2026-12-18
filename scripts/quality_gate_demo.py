"""The quality gate in action: a month arrives with ten days missing.

Staging is rebuilt from the broken raw data, the audit fails, and the marts
keep the previous, correct version of the month. Then the month is restored.
Prints a JSON summary.
"""

import json
import sys
from datetime import date

from platform_lite.clickhouse import client, scalar
from platform_lite.extract import load_month
from platform_lite.models import CHECKS, build_staging
from platform_lite.quality import QualityError, load_suite, run_suite
from platform_lite.settings import get_settings

MONTH = date.fromisoformat(sys.argv[1] if len(sys.argv) > 1 else "2024-02-01")


def mart_trips(ch) -> int:  # type: ignore[no-untyped-def]
    return int(
        scalar(ch, "SELECT sum(trips) FROM marts.daily_zone WHERE source_month = {m:Date}", {"m": MONTH})
    )


def main() -> None:
    ch = client(get_settings())
    before = mart_trips(ch)

    # The source "lost" days 10-19 of the month.
    ch.command(
        "ALTER TABLE raw.trips DELETE WHERE source_month = {m:Date} "
        "AND toDayOfMonth(pickup_at) BETWEEN 10 AND 19",
        parameters={"m": MONTH},
    )
    build_staging(ch, MONTH)
    try:
        run_suite(ch, load_suite(CHECKS / "stg_trips.yml"), month=MONTH, run_id="quality-gate-demo",  # type: ignore[arg-type]
                  dag_id="taxi_trips")  # fmt: skip
        blocked, failed = False, []
    except QualityError as exc:
        blocked, failed = True, [f"{r.name}: {r.observed} (expected {r.expected})" for r in exc.failed]
    after = mart_trips(ch)

    # Restore the month from the cached file.
    path = get_settings().data_dir / "tlc" / f"yellow_tripdata_{MONTH:%Y-%m}.parquet"
    load_month(ch, path, MONTH)
    build_staging(ch, MONTH)

    print(json.dumps({"month": str(MONTH), "audit_blocked_publish": blocked, "failed_checks": failed,
                      "mart_trips_before": before, "mart_trips_after": after}, indent=2))  # fmt: skip


if __name__ == "__main__":
    main()
