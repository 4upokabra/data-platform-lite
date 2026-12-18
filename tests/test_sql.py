from platform_lite.clickhouse import SQL, model_sql, split_statements

MARTS = {"daily_zone": "mart_daily_zone", "hourly_demand": "mart_hourly_demand"}


def test_ddl_splits_into_statements():
    total = 0
    for file in (SQL / "ddl").iterdir():
        if file.name.endswith(".sql"):
            statements = split_statements(file.read_text(encoding="utf-8"))
            assert all(s.upper().startswith(("CREATE", "ALTER")) for s in statements)
            total += len(statements)
    assert total >= 10


def test_models_are_parameterized_by_month():
    for name in ["stg_trips", *MARTS.values()]:
        sql = model_sql(name)
        assert "{month:Date}" in sql
        assert sql.lstrip().startswith(("--", "INSERT"))


def test_marts_write_to_their_staging_twin():
    for mart, model in MARTS.items():
        assert f"INSERT INTO marts.{mart}__staging" in model_sql(model)


def test_watermark_keeps_source_precision():
    # Postgres timestamptz has microseconds; a coarser watermark re-reads rows forever.
    ddl = "".join(f.read_text(encoding="utf-8") for f in (SQL / "ddl").iterdir() if f.name.endswith(".sql"))
    assert "value      DateTime64(6, 'UTC')" in ddl
    assert "DateTime64(3" not in ddl
