"""NYC TLC yellow taxi trips: monthly Parquet files -> raw.trips."""

import logging
import time
from collections.abc import Iterator
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import requests
from clickhouse_connect.driver.client import Client

log = logging.getLogger(__name__)

TLC_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month:%Y-%m}.parquet"

# source column -> (our name, Arrow type ClickHouse accepts for the target column)
COLUMNS: dict[str, tuple[str, pa.DataType]] = {
    "VendorID": ("vendor_id", pa.uint8()),
    "tpep_pickup_datetime": ("pickup_at", pa.timestamp("s")),
    "tpep_dropoff_datetime": ("dropoff_at", pa.timestamp("s")),
    "passenger_count": ("passenger_count", pa.uint8()),
    "trip_distance": ("trip_distance", pa.float32()),
    "PULocationID": ("pu_location_id", pa.uint16()),
    "DOLocationID": ("do_location_id", pa.uint16()),
    "payment_type": ("payment_type", pa.uint8()),
    "fare_amount": ("fare_amount", pa.decimal128(10, 2)),
    "tip_amount": ("tip_amount", pa.decimal128(10, 2)),
    "total_amount": ("total_amount", pa.decimal128(10, 2)),
}
NULLABLE = {"passenger_count"}
DECIMAL_LIMIT = 99_999_999  # Decimal(10, 2); a few rows in the source are absurd


def download(month: date, dest: Path, url_template: str = TLC_URL) -> Path:
    """Downloads the month's file once; a rerun reuses it if the size matches."""
    dest.mkdir(parents=True, exist_ok=True)
    url = url_template.format(month=month)
    path = dest / url.rsplit("/", 1)[-1]
    expected = int(requests.head(url, timeout=30, allow_redirects=True).headers.get("Content-Length", 0))
    if path.exists() and path.stat().st_size == expected:
        log.info("reusing %s", path)
        return path
    tmp = path.with_suffix(".part")
    with requests.get(url, stream=True, timeout=120) as response:
        response.raise_for_status()
        with tmp.open("wb") as f:
            for chunk in response.iter_content(1 << 20):
                f.write(chunk)
    tmp.replace(path)  # atomic: a half-downloaded file never has the final name
    return path


def normalize(batch: pa.RecordBatch, month: date) -> pa.Table:
    """Renames and casts one batch to the raw.trips columns."""
    arrays, names = [], []
    for source, (name, target) in COLUMNS.items():
        column = batch.column(source)
        if pa.types.is_decimal(target):
            column = pc.round(column.cast(pa.float64()), 2)
            column = pc.if_else(pc.greater(pc.abs(column), DECIMAL_LIMIT), 0.0, column)
            column = pc.fill_null(column, 0.0)
        elif pa.types.is_integer(target):
            column = pc.cast(column, pa.int64(), safe=False)
            if name not in NULLABLE:
                column = pc.fill_null(column, 0)
            column = pc.max_element_wise(column, 0, skip_nulls=False)  # no negative codes
        arrays.append(column.cast(target, safe=False))
        names.append(name)
    table = pa.Table.from_arrays(arrays, names=names)
    months = pa.array([month] * table.num_rows, type=pa.date32())
    return table.append_column("source_month", months)


def read_batches(path: Path, month: date, batch_size: int = 500_000) -> Iterator[pa.Table]:
    parquet = pq.ParquetFile(path)
    for batch in parquet.iter_batches(batch_size=batch_size, columns=list(COLUMNS)):
        yield normalize(batch, month)


def load_month(ch: Client, path: Path, month: date) -> int:
    """Idempotent: the month's partition is dropped first, then refilled."""
    started = time.monotonic()
    ch.command(f"ALTER TABLE raw.trips DROP PARTITION '{month.isoformat()}'")
    rows = 0
    for table in read_batches(path, month):
        ch.insert_arrow("raw.trips", table)
        rows += table.num_rows
    log.info("loaded %d rows of %s in %.1fs", rows, month, time.monotonic() - started)
    return rows
