"""Staging and marts, with write - audit - publish for the marts."""

import logging
from datetime import date
from importlib import resources

from clickhouse_connect.driver.client import Client

from platform_lite.clickhouse import model_sql, scalar
from platform_lite.quality import load_suite, run_suite

log = logging.getLogger(__name__)
CHECKS = resources.files("platform_lite") / "checks"

# mart name -> model file
MARTS = {"daily_zone": "mart_daily_zone", "hourly_demand": "mart_hourly_demand"}


def build_staging(ch: Client, month: date) -> int:
    ch.command(f"ALTER TABLE stg.trips DROP PARTITION '{month.isoformat()}'")
    ch.command(model_sql("stg_trips"), parameters={"month": month})
    return int(scalar(ch, "SELECT count() FROM stg.trips WHERE source_month = {m:Date}", {"m": month}))


def publish_mart(ch: Client, mart: str, month: date, *, run_id: str, dag_id: str) -> int:
    """Build the month in marts.<mart>__staging, audit it there, and only if
    every check passes swap the partition into marts.<mart>. REPLACE PARTITION
    is atomic: readers see either the old month or the new one."""
    staging = f"marts.{mart}__staging"
    ch.command(f"TRUNCATE TABLE {staging}")
    ch.command(model_sql(MARTS[mart]), parameters={"month": month})
    suite = load_suite(CHECKS / "marts.yml", mart)  # type: ignore[arg-type]
    run_suite(ch, suite, month=month, run_id=run_id, dag_id=dag_id)  # raises on failure
    ch.command(f"ALTER TABLE marts.{mart} REPLACE PARTITION '{month.isoformat()}' FROM {staging}")
    rows = int(scalar(ch, f"SELECT count() FROM marts.{mart} WHERE source_month = {{m:Date}}", {"m": month}))
    log.info("published %s for %s: %d rows", mart, month, rows)
    return rows
