
"""IceCream event channels.

Never pass credentials, tokens or secrets to these loggers.

Creates separate logs for webhook, alerts, states, login,
LTP, instruments, orders, execution and errors.
"""

import logging
from datetime import datetime
from zoneinfo import ZoneInfo
from logging.handlers import RotatingFileHandler

from config import LOG_DIR, IC_ENABLED, IC_CONSOLE_CHANNELS

try:
    from icecream import IceCreamDebugger
except ImportError:
    IceCreamDebugger = None


LOG_DIR.mkdir(parents=True, exist_ok=True)

TIMEZONE = ZoneInfo("Asia/Kolkata")

_CHANNELS = (
    "webhook",
    "alert",
    "state",
    "login",
    "ltp",
    "instrument",
    "order",
    "execution",
    "error",
)


def _logger(name):
    lg = logging.getLogger(f"icecream.{name}")
    lg.setLevel(logging.INFO)
    lg.propagate = False

    if not lg.handlers:
        handler = RotatingFileHandler(
            LOG_DIR / f"ic_{name}.log",
            maxBytes=5 * 1024 * 1024,
            backupCount=3,
            encoding="utf-8"
        )

        handler.setFormatter(logging.Formatter("%(message)s"))
        lg.addHandler(handler)

    return lg


_all = _logger("all")


def _make(name):

    def output(message):
        timestamp = datetime.now(TIMEZONE).isoformat(
            timespec="milliseconds"
        )

        line = (
            f"{timestamp} | "
            f"{name.upper():<10} | "
            f"{message}"
        )

        try:
            _logger(name).info(line)
            _all.info(line)

            if (
                "all" in IC_CONSOLE_CHANNELS
                or name in IC_CONSOLE_CHANNELS
            ):
                print(line, flush=True)

        except Exception:
            logging.getLogger(__name__).exception(
                "Failed to write IceCream event log"
            )

    if IC_ENABLED and IceCreamDebugger:
        return IceCreamDebugger(
            prefix="",
            outputFunction=output,
            includeContext=False
        )

    return lambda *args, **kwargs: None


ic_webhook = _make("webhook")
ic_alert = _make("alert")
ic_state = _make("state")
ic_login = _make("login")
ic_ltp = _make("ltp")
ic_instrument = _make("instrument")
ic_order = _make("order")
ic_execution = _make("execution")
ic_error = _make("error")
