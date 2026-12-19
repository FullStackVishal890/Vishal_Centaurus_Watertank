import logging

import requests

from config_loader import load_config

logger = logging.getLogger(__name__)

_HTTP_TIMEOUT_SEC = 10
_cfg = None


def configure(cfg=None):
    """Store Telegram configuration."""
    global _cfg
    _cfg = cfg if cfg is not None else load_config()
    return _cfg


def send_telegram_alert(message):
    """Send an alert message via Telegram Bot API; never raises on failure."""
    global _cfg
    try:
        if _cfg is None:
            _cfg = load_config()
        tg = _cfg.get("telegram", {})
        if not tg.get("enabled", False):
            return False

        bot_token = (tg.get("bot_token") or "").strip()
        chat_id = str(tg.get("chat_id") or "").strip()
        if not bot_token or not chat_id or "YOUR_TELEGRAM" in bot_token:
            logger.warning("Telegram enabled in config but bot_token/chat_id is not configured")
            return False

        url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
        resp = requests.post(
            url,
            json={"chat_id": chat_id, "text": message},
            timeout=_HTTP_TIMEOUT_SEC,
        )
        resp.raise_for_status()
        logger.info("Sent Telegram alert successfully")
        return True
    except requests.RequestException as exc:
        logger.exception("Telegram HTTP error: %s", exc)
        return False
    except Exception as exc:
        logger.exception("Unexpected error sending Telegram alert: %s", exc)
        return False
