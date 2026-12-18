from importlib import resources
from typing import Any

import clickhouse_connect
from clickhouse_connect.driver.client import Client

from platform_lite.settings import Settings

SQL = resources.files("platform_lite") / "sql"


def client(s: Settings) -> Client:
    return clickhouse_connect.get_client(
        host=s.ch_host,
        port=s.ch_port,
        username=s.ch_user,
        password=s.ch_password,
        # ALTER ... DROP PARTITION waits for completion before the next INSERT
        settings={"mutations_sync": 2},
    )


def split_statements(text: str) -> list[str]:
    lines = [line for line in text.splitlines() if not line.strip().startswith("--")]
    return [part.strip() for part in "\n".join(lines).split(";") if part.strip()]


def apply_ddl(ch: Client) -> None:
    """Idempotent: every statement is CREATE ... IF NOT EXISTS."""
    for file in sorted((SQL / "ddl").iterdir(), key=lambda f: f.name):
        if file.name.endswith(".sql"):
            for statement in split_statements(file.read_text(encoding="utf-8")):
                ch.command(statement)


def model_sql(name: str) -> str:
    return (SQL / "models" / f"{name}.sql").read_text(encoding="utf-8")


def scalar(ch: Client, sql: str, params: dict[str, Any] | None = None) -> Any:
    return ch.query(sql, parameters=params or {}).first_row[0]
