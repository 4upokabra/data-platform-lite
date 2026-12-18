"""Data quality checks as code: YAML suites -> SQL against ClickHouse.

The idea is the same as SodaCL or Great Expectations (declarative checks,
results stored, errors block the pipeline), in ~150 lines that run in the
Airflow worker without a heavy dependency. Every result goes to
meta.quality_results; the Grafana dashboard reads it.

Check types:
    row_count: {min, max}           unique: [cols]          not_null: [cols]
    range: {column, min, max}       accepted_values: {column, values}
    schema: {col: type}             coverage_days: {column, min_days}
    referential: {column, ref}      equal: {left: SQL, right: SQL}
"""

import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import yaml
from clickhouse_connect.driver.client import Client

log = logging.getLogger(__name__)


class QualityError(Exception):
    def __init__(self, failed: list["CheckResult"]) -> None:
        names = ", ".join(
            f"{r.table}: {r.name} (observed {r.observed}, expected {r.expected})" for r in failed
        )
        super().__init__(f"{len(failed)} quality check(s) failed: {names}")
        self.failed = failed


@dataclass(frozen=True)
class CheckResult:
    table: str
    name: str
    passed: bool
    observed: str
    expected: str
    severity: str = "error"


Query = Callable[[str], Any]  # SQL -> scalar


def _sql_value(value: object) -> str:
    return f"'{value}'" if isinstance(value, str) else str(value)


def evaluate(table: str, where: str, check: dict[str, Any], query: Query) -> CheckResult:
    name = check["name"]
    severity = check.get("severity", "error")
    base = f"FROM {table} WHERE {where}"

    def result(passed: bool, observed: object, expected: str) -> CheckResult:
        return CheckResult(table, name, bool(passed), str(observed), expected, severity)

    if "row_count" in check:
        spec = check["row_count"]
        n = query(f"SELECT count() {base}")
        ok = n >= spec.get("min", 0) and n <= spec.get("max", float("inf"))
        return result(ok, n, f"{spec.get('min', 0)}..{spec.get('max', 'inf')}")
    if "unique" in check:
        cols = ", ".join(check["unique"])
        dupes = query(f"SELECT count() - uniqExact(tuple({cols})) {base}")
        return result(dupes == 0, dupes, "0 duplicates")
    if "not_null" in check:
        conditions = " OR ".join(f"isNull({c})" for c in check["not_null"])
        nulls = query(f"SELECT countIf({conditions}) {base}")
        return result(nulls == 0, nulls, "0 nulls")
    if "range" in check:
        spec = check["range"]
        col = spec["column"]
        bounds = []
        if "min" in spec:
            bounds.append(f"{col} < {spec['min']}")
        if "max" in spec:
            bounds.append(f"{col} > {spec['max']}")
        bad = query(f"SELECT countIf({' OR '.join(bounds)}) {base}")
        return result(bad == 0, bad, f"0 rows outside {spec.get('min', '-inf')}..{spec.get('max', 'inf')}")
    if "accepted_values" in check:
        spec = check["accepted_values"]
        values = ", ".join(_sql_value(v) for v in spec["values"])
        bad = query(f"SELECT countIf({spec['column']} NOT IN ({values})) {base}")
        return result(bad == 0, bad, "0 unexpected values")
    if "coverage_days" in check:
        spec = check["coverage_days"]
        days = query(f"SELECT uniqExact(toDate({spec['column']})) {base}")
        return result(days >= spec["min_days"], days, f">= {spec['min_days']} days")
    if "referential" in check:
        spec = check["referential"]
        orphans = query(f"SELECT countIf({spec['column']} NOT IN ({spec['ref']})) {base}")
        return result(orphans == 0, orphans, "0 orphans")
    if "equal" in check:
        left, right = query(check["equal"]["left"]), query(check["equal"]["right"])
        return result(left == right, f"{left} vs {right}", "equal")
    if "schema" in check:
        database, _, name_part = table.split()[0].partition(".")
        mismatches = []
        for column, expected_type in check["schema"].items():
            actual = query(
                f"SELECT any(type) FROM system.columns WHERE database = '{database}' "
                f"AND table = '{name_part}' AND name = '{column}'"
            )
            if actual != expected_type:
                mismatches.append(f"{column}: {actual or 'missing'}")
        return result(not mismatches, "; ".join(mismatches) or "ok", "declared types")
    raise ValueError(f"unknown check in {name!r}: {sorted(check)}")


def render(text: str, month: date | None) -> str:
    """Suites use the {month:Date} placeholder of the SQL models."""
    return text.replace("{month:Date}", f"toDate('{month.isoformat()}')") if month else text


def run_suite(
    ch: Client,
    suite: dict[str, Any],
    *,
    month: date | None,
    run_id: str,
    dag_id: str,
    query: Query | None = None,
) -> list[CheckResult]:
    """Runs a suite, stores the results, raises QualityError on failed error-level checks."""
    run_query = query or (lambda sql: ch.query(sql).first_row[0])
    table, where = suite["table"], render(suite.get("where", "1 = 1"), month)
    results = []
    for check in suite["checks"]:
        rendered = yaml.safe_load(render(yaml.safe_dump(check), month))
        results.append(evaluate(table, where, rendered, run_query))
    ch.insert(
        "meta.quality_results",
        [[run_id, dag_id, r.table, r.name, r.passed, r.observed, r.expected] for r in results],
        column_names=["run_id", "dag_id", "table_name", "check_name", "passed", "observed", "expected"],
    )
    for r in results:
        log.log(logging.INFO if r.passed else logging.WARNING, "%s %s: %s (%s)",
                "PASS" if r.passed else "FAIL", r.name, r.observed, r.expected)  # fmt: skip
    failed = [r for r in results if not r.passed and r.severity == "error"]
    if failed:
        raise QualityError(failed)
    return results


def load_suite(path: Path, key: str | None = None) -> dict[str, Any]:
    data: dict[str, Any] = yaml.safe_load(path.read_text(encoding="utf-8"))
    return data[key] if key else data
