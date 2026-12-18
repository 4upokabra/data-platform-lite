import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    ch_host: str
    ch_port: int
    ch_user: str
    ch_password: str
    ops_dsn: str
    data_dir: Path
    telegram_token: str
    telegram_chat_id: str


def get_settings() -> Settings:
    """Read at call time, not at import: tasks see the environment they run in."""
    return Settings(
        ch_host=os.getenv("CH_HOST", "localhost"),
        ch_port=int(os.getenv("CH_PORT", "8123")),
        ch_user=os.getenv("CH_USER", "default"),
        ch_password=os.getenv("CH_PASSWORD", ""),
        ops_dsn=os.getenv("OPS_DSN", "postgresql://ops:ops@localhost:5433/ops"),
        data_dir=Path(os.getenv("DATA_DIR", "/opt/airflow/data")),
        telegram_token=os.getenv("TELEGRAM_BOT_TOKEN", ""),
        telegram_chat_id=os.getenv("TELEGRAM_CHAT_ID", ""),
    )
