"""Failure alerts to Telegram. Without a token they only go to the log."""

import logging
from typing import Any

import requests

from platform_lite.settings import get_settings

log = logging.getLogger(__name__)


def send(text: str) -> None:
    s = get_settings()
    if not (s.telegram_token and s.telegram_chat_id):
        log.warning("ALERT (Telegram not configured): %s", text)
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{s.telegram_token}/sendMessage",
            json={"chat_id": s.telegram_chat_id, "text": text[:4000]},
            timeout=10,
        ).raise_for_status()
    except requests.RequestException:
        log.exception("could not send the alert")  # an alert must not fail the task


def on_failure(context: dict[str, Any]) -> None:
    """Airflow on_failure_callback."""
    ti = context["task_instance"]
    send(
        f"❌ {ti.dag_id}.{ti.task_id} failed\n"
        f"run: {context.get('run_id')}\n"
        f"error: {context.get('exception')}\n"
        f"log: {ti.log_url}"
    )
