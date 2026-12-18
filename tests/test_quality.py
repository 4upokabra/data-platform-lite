from datetime import date

import pytest

from platform_lite.models import CHECKS
from platform_lite.quality import QualityError, evaluate, load_suite, render, run_suite


class FakeCH:
    def __init__(self):
        self.inserted = []

    def insert(self, table, rows, column_names):
        self.inserted += rows


def answers(mapping):
    """query() that answers by the first matching SQL fragment."""
    seen = []

    def query(sql):
        seen.append(sql)
        for fragment, value in mapping.items():
            if fragment in sql:
                return value
        raise AssertionError(f"unexpected SQL: {sql}")

    query.seen = seen
    return query


@pytest.mark.parametrize(
    ("check", "value", "passed"),
    [
        ({"name": "rows", "row_count": {"min": 10}}, 9, False),
        ({"name": "rows", "row_count": {"min": 10, "max": 20}}, 15, True),
        ({"name": "uniq", "unique": ["a", "b"]}, 0, True),
        ({"name": "uniq", "unique": ["a"]}, 3, False),
        ({"name": "nn", "not_null": ["a"]}, 0, True),
        ({"name": "range", "range": {"column": "x", "min": 0, "max": 5}}, 1, False),
        ({"name": "vals", "accepted_values": {"column": "c", "values": [1, "b"]}}, 0, True),
        ({"name": "days", "coverage_days": {"column": "d", "min_days": 28}}, 27, False),
        ({"name": "ref", "referential": {"column": "z", "ref": "SELECT id FROM dim"}}, 0, True),
    ],
)
def test_check_types(check, value, passed):
    query = answers({"SELECT": value})
    result = evaluate("t", "1 = 1", check, query)
    assert result.passed is passed
    assert "FROM t WHERE 1 = 1" in query.seen[0]


def test_generated_sql():
    query = answers({"SELECT": 0})
    evaluate("t", "w", {"name": "r", "range": {"column": "x", "min": 0, "max": 5}}, query)
    evaluate("t", "w", {"name": "v", "accepted_values": {"column": "c", "values": [1, "b"]}}, query)
    evaluate("t", "w", {"name": "u", "unique": ["a", "b"]}, query)
    assert "countIf(x < 0 OR x > 5)" in query.seen[0]
    assert "NOT IN (1, 'b')" in query.seen[1]
    assert "uniqExact(tuple(a, b))" in query.seen[2]


def test_equal_and_schema():
    eq = evaluate("t", "w", {"name": "e", "equal": {"left": "SELECT 1", "right": "SELECT 2"}},
                  answers({"SELECT 1": 5, "SELECT 2": 5}))  # fmt: skip
    assert eq.passed
    schema = evaluate("db.t", "w", {"name": "s", "schema": {"a": "UInt8", "b": "String"}},
                      answers({"name = 'a'": "UInt8", "name = 'b'": "UInt16"}))  # fmt: skip
    assert not schema.passed
    assert "b: UInt16" in schema.observed


def test_suite_fails_on_errors_but_not_on_warnings():
    ch = FakeCH()
    suite = {
        "table": "t",
        "where": "m = {month:Date}",
        "checks": [
            {"name": "rows", "row_count": {"min": 1}},
            {"name": "soft", "unique": ["a"], "severity": "warn"},
        ],
    }
    results = run_suite(ch, suite, month=date(2024, 1, 1), run_id="r", dag_id="d",
                        query=answers({"count() FROM": 5, "uniqExact": 2}))  # fmt: skip
    assert [r.passed for r in results] == [True, False]
    assert len(ch.inserted) == 2  # every result is stored

    suite["checks"][1]["severity"] = "error"
    with pytest.raises(QualityError, match="soft"):
        run_suite(ch, suite, month=date(2024, 1, 1), run_id="r", dag_id="d",
                  query=answers({"count() FROM": 5, "uniqExact": 2}))  # fmt: skip


def test_month_placeholder():
    assert render("m = {month:Date}", date(2024, 3, 1)) == "m = toDate('2024-03-01')"


def test_shipped_suites_are_valid():
    for path in CHECKS.iterdir():
        if not path.name.endswith(".yml"):
            continue
        data = load_suite(path)
        suites = [data] if "checks" in data else list(data.values())
        for suite in suites:
            for check in suite["checks"]:
                # each check renders to SQL without errors
                evaluate(
                    suite["table"], "1 = 1", check, answers({"": "UInt64"} if "schema" in check else {"": 0})
                )
