"""Incremental load from the operational Postgres by updated_at.

Only rows changed since the last run are read. The watermark (newest
updated_at loaded) lives in ClickHouse, next to the data, so it moves only
when the data is in.

Transactions that commit late can carry an updated_at older than the
watermark. So each run re-reads a small overlap window; the target table is a
ReplacingMergeTree keyed by the row id, and re-loading a row is harmless.
"""

import logging
import os
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

from clickhouse_connect.driver.client import Client

log = logging.getLogger(__name__)

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
ZONE_COLUMNS = ["location_id", "borough", "zone", "service_zone", "updated_at"]


class Cursor(Protocol):
    def execute(self, sql: str, params: Sequence[Any]) -> Any: ...
    def fetchmany(self, size: int) -> list[tuple[Any, ...]]: ...


def get_watermark(ch: Client, source: str) -> datetime:
    rows = ch.query(
        "SELECT value FROM meta.watermarks FINAL WHERE source = {s:String}", parameters={"s": source}
    ).result_rows
    if not rows:
        return EPOCH
    value: datetime = rows[0][0]
    return value if value.tzinfo else value.replace(tzinfo=UTC)


def set_watermark(ch: Client, source: str, value: datetime) -> None:
    ch.insert("meta.watermarks", [[source, value]], column_names=["source", "value"])


def changed_rows(
    cursor: Cursor, since: datetime, overlap: timedelta, batch_size: int
) -> Iterator[list[tuple[Any, ...]]]:
    cursor.execute(
        "SELECT location_id, borough, zone, service_zone, updated_at FROM zones "
        "WHERE updated_at > %s ORDER BY updated_at, location_id",
        (since - overlap,),
    )
    while batch := cursor.fetchmany(batch_size):
        yield batch


def sync_zones(
    cursor: Cursor,
    ch: Client,
    *,
    overlap: timedelta | None = None,
    batch_size: int = 5000,
) -> tuple[int, datetime]:
    """Returns (rows loaded, new watermark)."""
    if overlap is None:
        overlap = timedelta(seconds=int(os.getenv("OPS_OVERLAP_SECONDS", "300")))
    since = get_watermark(ch, "ops.zones")
    newest, total = since, 0
    for batch in changed_rows(cursor, since, overlap, batch_size):
        ch.insert("raw.zones", [list(row) for row in batch], column_names=ZONE_COLUMNS)
        total += len(batch)
        newest = max(newest, max(row[4] for row in batch))
    if newest > since:
        set_watermark(ch, "ops.zones", newest)
    log.info("zones: %d rows since %s, watermark %s", total, since, newest)
    return total, newest
