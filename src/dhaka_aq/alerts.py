"""Alerting. Sends to Telegram when configured, always writes to the log."""
from __future__ import annotations

import requests

from . import config
from .logging_setup import get_logger

log = get_logger("alerts")


def send(message: str, level: str = "error") -> None:
    text = f"[Dhaka AQ pipeline] {level.upper()}: {message}"
    getattr(log, "error" if level == "error" else "warning")(text)
    if not (config.TELEGRAM_BOT_TOKEN and config.TELEGRAM_CHAT_ID):
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{config.TELEGRAM_BOT_TOKEN}/sendMessage",
            json={"chat_id": config.TELEGRAM_CHAT_ID, "text": text},
            timeout=10,
        )
    except requests.RequestException as exc:  # alerting must never break the pipeline
        log.warning("telegram delivery failed: %s", exc)
