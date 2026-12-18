from platform_lite.clickhouse import SQL, model_sql, split_statements
from platform_lite.models import MARTS


def test_ddl_splits_into_statements():
    total = 0
    for file in (SQL / "ddl").iterdir():
        if file.name.endswith(".sql"):
            statements = split_statements(file.read_text(encoding="utf-8"))
            assert all(s.upper().startswith("CREATE") for s in statements)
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
