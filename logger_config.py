"""Creates the main log file:

logs/webhook_trading.log

Records timestamps, information, warnings, errors and exceptions. It also rotates old log files so they don't grow indefinitely."""
import logging
from logging.handlers import RotatingFileHandler
from config import LOG_DIR

LOG_DIR.mkdir(parents=True, exist_ok=True)


def configure_logging():
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    if getattr(root, "_webhook_configured", False):
        return
    fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(name)s | %(message)s", "%Y-%m-%d %H:%M:%S")
    console = logging.StreamHandler()
    console.setFormatter(fmt)
    file_handler = RotatingFileHandler(LOG_DIR / "webhook_trading.log", maxBytes=5 * 1024 * 1024, backupCount=5, encoding="utf-8")
    file_handler.setFormatter(fmt)
    root.addHandler(console)
    root.addHandler(file_handler)
    root._webhook_configured = True


def get_logger(name):
    configure_logging()
    return logging.getLogger(name)
