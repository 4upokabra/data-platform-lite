from datetime import date, datetime

import pyarrow as pa
import pyarrow.parquet as pq

from platform_lite.extract import COLUMNS, read_batches


def tlc_file(path):
    table = pa.table(
        {
            "VendorID": pa.array([1, 2, None], pa.int32()),
            "tpep_pickup_datetime": pa.array(
                [datetime(2024, 1, 1, 8, 0, 0, 123456), datetime(2024, 1, 2, 9), datetime(2023, 12, 31, 23)],
                pa.timestamp("us"),
            ),
            "tpep_dropoff_datetime": pa.array(
                [datetime(2024, 1, 1, 8, 20), datetime(2024, 1, 2, 9, 5), datetime(2024, 1, 1, 0, 10)],
                pa.timestamp("us"),
            ),
            "passenger_count": pa.array([1.0, None, 2.0], pa.float64()),
            "trip_distance": [2.5, 0.0, 1.2],
            "PULocationID": pa.array([132, 236, 264], pa.int64()),
            "DOLocationID": pa.array([1, 2, 3], pa.int64()),
            "payment_type": pa.array([1, None, 2], pa.int64()),
            "fare_amount": [10.555, -5.0, 1e12],
            "tip_amount": [2.0, 0.0, None],
            "total_amount": [14.3, -5.0, 3.0],
            "extra": [0.5, 0.5, 0.5],  # a column we do not load
        }
    )
    pq.write_table(table, path)


def test_normalize_matches_raw_trips(tmp_path):
    path = tmp_path / "yellow_tripdata_2024-01.parquet"
    tlc_file(path)

    [table] = list(read_batches(path, date(2024, 1, 1)))

    assert table.column_names == [name for name, _ in COLUMNS.values()] + ["source_month"]
    rows = table.to_pylist()
    assert rows[0]["vendor_id"] == 1
    assert rows[2]["vendor_id"] == 0  # null code -> 0
    assert rows[0]["pickup_at"] == datetime(2024, 1, 1, 8, 0, 0)  # seconds precision
    assert rows[1]["passenger_count"] is None  # stays nullable
    assert rows[1]["payment_type"] == 0
    assert str(rows[0]["fare_amount"]) == "10.56"
    assert str(rows[2]["fare_amount"]) == "0.00"  # absurd value out of Decimal(10, 2) range
    assert str(rows[2]["tip_amount"]) == "0.00"
    assert rows[0]["source_month"] == date(2024, 1, 1)
    assert table.schema.field("pu_location_id").type == pa.uint16()


def test_batches(tmp_path):
    path = tmp_path / "f.parquet"
    tlc_file(path)
    assert sum(t.num_rows for t in read_batches(path, date(2024, 1, 1), batch_size=2)) == 3
