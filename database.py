"""database.py"""

"""This file manages the SQLite database.

It stores:
- Every received alert and its unique ID.
- Alert processing status.
- Every order submission and broker order ID.
- Filled quantities and order status.
- Current trading state.
- Historical processing events.
- XTS login attempt history.
"""

import sqlite3
import os
import re
import json
from contextlib import contextmanager
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
from config import DATABASE_PATH

DATABASE_PATH.parent.mkdir(parents=True, exist_ok=True)


CLIENT_DB_PREFIX = re.sub(r"[^A-Za-z0-9_]", "_", os.getenv("CLIENT_DB_PREFIX", "client_default_"))
_TABLES = ("alerts", "orders", "trading_state", "event_log", "daily_trade_control", "strategy_trades", "target_orders", "xts_login_history")
class _NamespacedConnection(sqlite3.Connection):
    def _rewrite(self, sql):
        for table in sorted(_TABLES, key=len, reverse=True):
            sql = re.sub(rf"\b{table}\b", CLIENT_DB_PREFIX + table, sql)
        sql = re.sub(r"\b(idx_[A-Za-z0-9_]+)\b", lambda m: CLIENT_DB_PREFIX + m.group(1), sql)
        return sql
    def execute(self, sql, parameters=(), /):
        return super().execute(self._rewrite(sql), parameters)
    def executemany(self, sql, seq_of_parameters, /):
        return super().executemany(self._rewrite(sql), seq_of_parameters)
    def executescript(self, sql, /):
        return super().executescript(self._rewrite(sql))

@contextmanager
def connection():
    conn = sqlite3.connect(
        DATABASE_PATH,
        timeout=30,
        isolation_level=None,
        factory=_NamespacedConnection
    )
    conn.row_factory = sqlite3.Row

    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA foreign_keys=ON")
        yield conn
    finally:
        conn.close()


def timestamp_pair():
    now = datetime.now(timezone.utc)

    timestamp_utc = now.isoformat(
        timespec="milliseconds"
    ).replace("+00:00", "Z")

    timestamp_ist = now.astimezone(
        ZoneInfo("Asia/Kolkata")
    ).isoformat(timespec="milliseconds")

    return timestamp_utc, timestamp_ist


def now_iso():
    timestamp_utc, _ = timestamp_pair()
    return timestamp_utc


def init_db():
    with connection() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS alerts (
            alert_id TEXT PRIMARY KEY,
            signal INTEGER NOT NULL,
            symbol TEXT NOT NULL,
            option_type TEXT NOT NULL,
            status TEXT NOT NULL,
            received_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            message TEXT
        );

        CREATE TABLE IF NOT EXISTS orders (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            alert_id TEXT NOT NULL,
            leg TEXT NOT NULL,
            side TEXT NOT NULL,
            instrument_id INTEGER NOT NULL,
            exchange_segment TEXT NOT NULL,
            quantity INTEGER NOT NULL,
            limit_price REAL NOT NULL,
            order_unique_identifier TEXT NOT NULL UNIQUE,
            broker_order_id TEXT,
            broker_status TEXT,
            filled_quantity INTEGER DEFAULT 0,
            response_json TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY(alert_id) REFERENCES alerts(alert_id)
        );

        CREATE TABLE IF NOT EXISTS trading_state (
            id INTEGER PRIMARY KEY CHECK(id=1),
            state TEXT NOT NULL,
            symbol TEXT,
            option_type TEXT,
            expiry TEXT,
            strike REAL,
            tick_size REAL,
            instrument_id INTEGER,
            exchange_segment TEXT,
            quantity INTEGER NOT NULL DEFAULT 0,
            product_type TEXT,
            status TEXT NOT NULL DEFAULT 'READY',
            last_alert_id TEXT,
            updated_at TEXT NOT NULL
        );

        INSERT OR IGNORE INTO trading_state(
            id, state, status, updated_at
        )
        VALUES(1, 'NEUTRAL', 'READY', CURRENT_TIMESTAMP);

        CREATE TABLE IF NOT EXISTS event_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            alert_id TEXT,
            event TEXT NOT NULL,
            details TEXT,
            created_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS daily_trade_control (
            trading_date TEXT PRIMARY KEY,
            entry_used INTEGER NOT NULL DEFAULT 0,
            entry_alert_id TEXT,
            entry_in_progress INTEGER NOT NULL DEFAULT 0,
            pending_alert_id TEXT,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS strategy_trades (
            trade_id TEXT PRIMARY KEY,
            trading_date TEXT NOT NULL,
            entry_alert_id TEXT NOT NULL,
            state TEXT NOT NULL,
            symbol TEXT NOT NULL,
            option_type TEXT NOT NULL,
            expiry TEXT NOT NULL,
            strike REAL NOT NULL,
            instrument_id INTEGER NOT NULL,
            exchange_segment TEXT NOT NULL,
            tick_size REAL NOT NULL,
            lot_size INTEGER NOT NULL,
            lot_count INTEGER NOT NULL,
            original_quantity INTEGER NOT NULL,
            remaining_quantity INTEGER NOT NULL,
            average_entry_price REAL,
            product_type TEXT NOT NULL,
            entry_order_id TEXT,
            status TEXT NOT NULL,
            stop_alert_id TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS target_orders (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            trade_id TEXT NOT NULL,
            target_number INTEGER NOT NULL,
            target_points REAL NOT NULL,
            target_price REAL NOT NULL,
            quantity INTEGER NOT NULL,
            order_unique_identifier TEXT NOT NULL UNIQUE,
            broker_order_id TEXT,
            broker_status TEXT NOT NULL,
            filled_quantity INTEGER NOT NULL DEFAULT 0,
            average_price REAL,
            execution_time TEXT,
            response_json TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            UNIQUE(trade_id, target_number),
            FOREIGN KEY(trade_id) REFERENCES strategy_trades(trade_id)
        );

        CREATE TABLE IF NOT EXISTS xts_login_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            client_code TEXT NOT NULL,
            market_status TEXT NOT NULL,
            interactive_status TEXT NOT NULL,
            overall_status TEXT NOT NULL,
            market_message TEXT,
            interactive_message TEXT,
            attempted_at_utc TEXT NOT NULL,
            attempted_at_ist TEXT NOT NULL
        );
        """)
        # Safe, additive schema upgrades for databases created by the demo version.
        _ensure_column(c, "trading_state", "lot_size", "INTEGER")
        _ensure_column(c, "trading_state", "average_entry_price", "REAL")
        _ensure_column(c, "trading_state", "original_quantity", "INTEGER")
        _ensure_column(c, "trading_state", "trading_date", "TEXT")
        _ensure_column(c, "daily_trade_control", "entry_in_progress", "INTEGER NOT NULL DEFAULT 0")
        _ensure_column(c, "daily_trade_control", "pending_alert_id", "TEXT")
        _ensure_column(c, "orders", "average_price", "REAL")
        _ensure_column(c, "orders", "execution_time", "TEXT")


def _ensure_column(conn, table, column, definition):
    existing = {row[1] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}
    if column not in existing:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")


def claim_alert(alert_id, signal, symbol, option_type):
    with connection() as c:
        try:
            c.execute(
                """
                INSERT INTO alerts(
                    alert_id, signal, symbol, option_type,
                    status, received_at, updated_at
                )
                VALUES(?,?,?,?,?,?,?)
                """,
                (
                    alert_id,
                    signal,
                    symbol,
                    option_type,
                    "RECEIVED",
                    now_iso(),
                    now_iso()
                )
            )
            return True
        except sqlite3.IntegrityError:
            return False


def update_alert(alert_id, status, message=None):
    with connection() as c:
        c.execute(
            """
            UPDATE alerts
            SET status=?, message=?, updated_at=?
            WHERE alert_id=?
            """,
            (status, message, now_iso(), alert_id)
        )


def log_event(alert_id, event, details=""):
    timestamp_utc, timestamp_ist = timestamp_pair()

    if isinstance(details, dict):
        event_details = details.copy()
    else:
        event_details = {"message": str(details)}

    audit_record = {
        "timestamp_utc": timestamp_utc,
        "timestamp_ist": timestamp_ist,
        "details": event_details
    }

    details_json = json.dumps(
        audit_record,
        default=str,
        ensure_ascii=False
    )

    with connection() as c:
        cursor = c.execute(
            """
            INSERT INTO event_log(
                alert_id, event, details, created_at
            )
            VALUES (?, ?, ?, ?)
            """,
            (alert_id, event, details_json, timestamp_utc)
        )

        return cursor.lastrowid


def get_state():
    with connection() as c:
        row = c.execute(
            "SELECT * FROM trading_state WHERE id=1"
        ).fetchone()

        return dict(row)


def set_state(**values):
    allowed = {
        "state", "symbol", "option_type", "expiry",
        "strike", "tick_size", "instrument_id",
        "exchange_segment", "quantity", "product_type",
        "status", "last_alert_id", "lot_size", "average_entry_price",
        "original_quantity", "trading_date"
    }

    fields = {k: v for k, v in values.items() if k in allowed}
    fields["updated_at"] = now_iso()

    with connection() as c:
        c.execute(
            "UPDATE trading_state SET " +
            ",".join(f"{k}=?" for k in fields) +
            " WHERE id=1",
            tuple(fields.values())
        )


def save_order(**o):
    with connection() as c:
        c.execute(
            """
            INSERT INTO orders(
                alert_id, leg, side, instrument_id,
                exchange_segment, quantity, limit_price,
                order_unique_identifier, broker_order_id,
                broker_status, filled_quantity, response_json,
                created_at, updated_at
            )
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            (
                o["alert_id"],
                o["leg"],
                o["side"],
                o["instrument_id"],
                o["exchange_segment"],
                o["quantity"],
                o["limit_price"],
                o["order_unique_identifier"],
                o.get("broker_order_id"),
                o.get("broker_status"),
                o.get("filled_quantity", 0),
                o.get("response_json"),
                now_iso(),
                now_iso()
            )
        )


def update_order(unique_id, **values):
    allowed = {
        "broker_order_id",
        "broker_status",
        "filled_quantity",
        "response_json", "average_price", "execution_time"
    }

    fields = {k: v for k, v in values.items() if k in allowed}
    fields["updated_at"] = now_iso()

    with connection() as c:
        c.execute(
            "UPDATE orders SET " +
            ",".join(f"{k}=?" for k in fields) +
            " WHERE order_unique_identifier=?",
            (*fields.values(), unique_id)
        )


def list_recent_alerts(limit=50):
    with connection() as c:
        return [
            dict(r)
            for r in c.execute(
                """
                SELECT * FROM alerts
                ORDER BY received_at DESC
                LIMIT ?
                """,
                (limit,)
            ).fetchall()
        ]


def list_recent_events(limit=100):
    with connection() as c:
        rows = c.execute(
            """
            SELECT id, alert_id, event, details, created_at
            FROM event_log
            ORDER BY id DESC
            LIMIT ?
            """,
            (limit,)
        ).fetchall()

        return [
            {
                **dict(row),
                "details": json.loads(row["details"])
                if row["details"] else {}
            }
            for row in rows
        ]


# --------------------------------------------------
# XTS LOGIN HISTORY FUNCTIONS
# --------------------------------------------------

def save_xts_login(
    client_code,
    market_status,
    interactive_status,
    market_message=None,
    interactive_message=None
):
    """
    Save the result of one XTS login attempt.

    Only login statuses and safe messages are stored.
    API keys, API secrets and session tokens are never stored.
    """

    timestamp_utc, timestamp_ist = timestamp_pair()

    overall_status = (
        "SUCCESS"
        if market_status == "SUCCESS"
        and interactive_status == "SUCCESS"
        else "FAILED"
    )

    with connection() as c:
        cursor = c.execute(
            """
            INSERT INTO xts_login_history(
                client_code,
                market_status,
                interactive_status,
                overall_status,
                market_message,
                interactive_message,
                attempted_at_utc,
                attempted_at_ist
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                client_code,
                market_status,
                interactive_status,
                overall_status,
                market_message,
                interactive_message,
                timestamp_utc,
                timestamp_ist
            )
        )

        return cursor.lastrowid


def get_latest_xts_login():
    """Return the most recent XTS login attempt."""

    with connection() as c:
        row = c.execute(
            """
            SELECT *
            FROM xts_login_history
            ORDER BY id DESC
            LIMIT 1
            """
        ).fetchone()

        return dict(row) if row else None


def list_recent_xts_logins(limit=20):
    """Return recent XTS login attempts."""

    with connection() as c:
        rows = c.execute(
            """
            SELECT *
            FROM xts_login_history
            ORDER BY id DESC
            LIMIT ?
            """,
            (limit,)
        ).fetchall()

        return [dict(row) for row in rows]


# --------------------------------------------------
# DAILY ENTRY CONTROL AND TARGET-BASED TRADE RECORDS
# --------------------------------------------------

def daily_entry_used(trading_date):
    with connection() as c:
        row = c.execute(
            "SELECT entry_used FROM daily_trade_control WHERE trading_date=?",
            (trading_date,)
        ).fetchone()
        return bool(row["entry_used"]) if row else False


def mark_daily_entry_used(trading_date, alert_id):
    with connection() as c:
        c.execute(
            """INSERT INTO daily_trade_control(
                   trading_date,entry_used,entry_alert_id,entry_in_progress,pending_alert_id,updated_at
               ) VALUES(?,1,?,0,NULL,?)
               ON CONFLICT(trading_date) DO UPDATE SET
               entry_used=1,entry_alert_id=excluded.entry_alert_id,
               entry_in_progress=0,pending_alert_id=NULL,updated_at=excluded.updated_at""",
            (trading_date, alert_id, now_iso())
        )


def save_strategy_trade(**trade):
    now = now_iso()
    fields = (
        "trade_id", "trading_date", "entry_alert_id", "state", "symbol",
        "option_type", "expiry", "strike", "instrument_id", "exchange_segment",
        "tick_size", "lot_size", "lot_count", "original_quantity",
        "remaining_quantity", "average_entry_price", "product_type",
        "entry_order_id", "status"
    )
    values = [trade[k] for k in fields]
    with connection() as c:
        c.execute(
            f"INSERT INTO strategy_trades({','.join(fields)},created_at,updated_at) "
            f"VALUES({','.join('?' for _ in fields)},?,?)",
            (*values, now, now)
        )


def get_active_strategy_trade():
    with connection() as c:
        row = c.execute(
            "SELECT * FROM strategy_trades WHERE status NOT IN ('CLOSED','ABORTED') "
            "ORDER BY created_at DESC LIMIT 1"
        ).fetchone()
        return dict(row) if row else None


def get_latest_strategy_trade():
    with connection() as c:
        row = c.execute(
            "SELECT * FROM strategy_trades ORDER BY created_at DESC LIMIT 1"
        ).fetchone()
        return dict(row) if row else None


def list_orders_for_alert(alert_id):
    with connection() as c:
        return [dict(row) for row in c.execute(
            "SELECT * FROM orders WHERE alert_id=? ORDER BY id",
            (alert_id,)
        ).fetchall()]


def update_strategy_trade(trade_id, **values):
    allowed = {
        "remaining_quantity", "status", "stop_alert_id", "average_entry_price",
        "entry_order_id", "state"
    }
    fields = {k: v for k, v in values.items() if k in allowed}
    if not fields:
        return
    fields["updated_at"] = now_iso()
    with connection() as c:
        c.execute(
            "UPDATE strategy_trades SET " + ",".join(f"{k}=?" for k in fields) +
            " WHERE trade_id=?",
            (*fields.values(), trade_id)
        )


def save_target_order(**target):
    now = now_iso()
    with connection() as c:
        c.execute(
            """INSERT INTO target_orders(
                trade_id,target_number,target_points,target_price,quantity,
                order_unique_identifier,broker_order_id,broker_status,filled_quantity,
                average_price,execution_time,response_json,created_at,updated_at
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                target["trade_id"], target["target_number"], target["target_points"],
                target["target_price"], target["quantity"],
                target["order_unique_identifier"], target.get("broker_order_id"),
                target.get("broker_status", "PREPARED"), target.get("filled_quantity", 0),
                target.get("average_price"), target.get("execution_time"),
                target.get("response_json"), now, now
            )
        )


def update_target_order(unique_id, **values):
    allowed = {
        "broker_order_id", "broker_status", "filled_quantity", "average_price",
        "execution_time", "response_json"
    }
    fields = {k: v for k, v in values.items() if k in allowed}
    if not fields:
        return
    fields["updated_at"] = now_iso()
    with connection() as c:
        c.execute(
            "UPDATE target_orders SET " + ",".join(f"{k}=?" for k in fields) +
            " WHERE order_unique_identifier=?",
            (*fields.values(), unique_id)
        )


def list_target_orders(trade_id):
    with connection() as c:
        return [dict(row) for row in c.execute(
            "SELECT * FROM target_orders WHERE trade_id=? ORDER BY target_number",
            (trade_id,)
        ).fetchall()]


def get_order_by_unique_id(unique_id):
    with connection() as c:
        row = c.execute(
            "SELECT * FROM orders WHERE order_unique_identifier=?",
            (unique_id,)
        ).fetchone()
        return dict(row) if row else None


def activate_strategy_trade(trade, state_values, trading_date, alert_id):
    """Atomically persist a fully filled entry, the daily lock, and active state."""
    now = now_iso()
    fields = (
        "trade_id", "trading_date", "entry_alert_id", "state", "symbol",
        "option_type", "expiry", "strike", "instrument_id", "exchange_segment",
        "tick_size", "lot_size", "lot_count", "original_quantity",
        "remaining_quantity", "average_entry_price", "product_type",
        "entry_order_id", "status"
    )
    values = [trade[k] for k in fields]
    state_allowed = {
        "state", "symbol", "option_type", "expiry", "strike", "tick_size",
        "instrument_id", "exchange_segment", "quantity", "product_type",
        "status", "last_alert_id", "lot_size", "average_entry_price",
        "original_quantity", "trading_date"
    }
    state_fields = {k: v for k, v in state_values.items() if k in state_allowed}
    state_fields["updated_at"] = now

    with connection() as c:
        c.execute("BEGIN IMMEDIATE")
        try:
            c.execute(
                f"INSERT INTO strategy_trades({','.join(fields)},created_at,updated_at) "
                f"VALUES({','.join('?' for _ in fields)},?,?)",
                (*values, now, now)
            )
            c.execute(
                """INSERT INTO daily_trade_control(
                       trading_date,entry_used,entry_alert_id,entry_in_progress,pending_alert_id,updated_at
                   ) VALUES(?,1,?,0,NULL,?)
                   ON CONFLICT(trading_date) DO UPDATE SET
                   entry_used=1,entry_alert_id=excluded.entry_alert_id,
                   entry_in_progress=0,pending_alert_id=NULL,updated_at=excluded.updated_at""",
                (trading_date, alert_id, now)
            )
            c.execute(
                "UPDATE trading_state SET " + ",".join(f"{k}=?" for k in state_fields) + " WHERE id=1",
                tuple(state_fields.values())
            )
            c.execute("COMMIT")
        except Exception:
            c.execute("ROLLBACK")
            raise


def get_latest_entry_order():
    with connection() as c:
        row = c.execute(
            "SELECT * FROM orders WHERE leg='ENTRY' ORDER BY id DESC LIMIT 1"
        ).fetchone()
        return dict(row) if row else None


def strategy_trade_exists_for_alert(alert_id):
    with connection() as c:
        row = c.execute(
            "SELECT 1 FROM strategy_trades WHERE entry_alert_id=? LIMIT 1",
            (alert_id,)
        ).fetchone()
        return bool(row)


def reserve_daily_entry(trading_date, alert_id):
    """Atomically reserve the day's single entry attempt across processes."""
    now = now_iso()
    with connection() as c:
        c.execute("BEGIN IMMEDIATE")
        try:
            row = c.execute(
                "SELECT entry_used, entry_in_progress FROM daily_trade_control WHERE trading_date=?",
                (trading_date,)
            ).fetchone()
            if row and (row["entry_used"] or row["entry_in_progress"]):
                c.execute("ROLLBACK")
                return False
            c.execute(
                """INSERT INTO daily_trade_control(
                    trading_date,entry_used,entry_alert_id,entry_in_progress,pending_alert_id,updated_at
                ) VALUES(?,0,NULL,1,?,?)
                ON CONFLICT(trading_date) DO UPDATE SET
                    entry_in_progress=1,pending_alert_id=excluded.pending_alert_id,
                    updated_at=excluded.updated_at""",
                (trading_date, alert_id, now)
            )
            c.execute("COMMIT")
            return True
        except Exception:
            c.execute("ROLLBACK")
            raise


def release_daily_entry_reservation(trading_date, alert_id):
    with connection() as c:
        c.execute(
            """UPDATE daily_trade_control
               SET entry_in_progress=0,pending_alert_id=NULL,updated_at=?
               WHERE trading_date=? AND pending_alert_id=? AND entry_used=0""",
            (now_iso(), trading_date, alert_id)
        )


def get_daily_trade_control(trading_date):
    with connection() as c:
        row = c.execute(
            "SELECT * FROM daily_trade_control WHERE trading_date=?",
            (trading_date,)
        ).fetchone()
        return dict(row) if row else None


def list_dashboard_orders(limit=500):
    """Return entry orders and target orders for the dashboard."""

    with connection() as c:

        entry_orders = [
            dict(row) for row in c.execute(
                """
                SELECT
                    o.id,
                    o.alert_id,
                    st.trade_id,
                    o.leg,
                    o.side,
                    o.instrument_id,
                    o.exchange_segment,
                    o.quantity,
                    o.limit_price AS order_price,
                    o.order_unique_identifier,
                    o.broker_order_id,
                    o.broker_status,
                    o.filled_quantity,
                    o.average_price,
                    o.execution_time,
                    o.response_json,
                    o.created_at,
                    o.updated_at,
                    a.symbol,
                    a.option_type,
                    'ENTRY' AS order_type
                FROM orders o
                LEFT JOIN alerts a
                    ON a.alert_id = o.alert_id
                LEFT JOIN strategy_trades st
                    ON st.entry_order_id = o.order_unique_identifier
                ORDER BY o.id DESC
                LIMIT ?
                """,
                (limit,)
            ).fetchall()
        ]

        target_orders = [
            dict(row) for row in c.execute(
                """
                SELECT
                    t.id,
                    st.entry_alert_id AS alert_id,
                    st.trade_id,
                    'TARGET' AS leg,
                    'SELL' AS side,
                    st.instrument_id,
                    st.exchange_segment,
                    t.quantity,
                    t.target_price AS order_price,
                    t.order_unique_identifier,
                    t.broker_order_id,
                    t.broker_status,
                    t.filled_quantity,
                    t.average_price,
                    t.execution_time,
                    t.response_json,
                    t.created_at,
                    t.updated_at,
                    st.symbol,
                    st.option_type,
                    t.target_number,
                    t.target_points,
                    'TARGET' AS order_type
                FROM target_orders t
                JOIN strategy_trades st
                    ON st.trade_id = t.trade_id
                ORDER BY t.id DESC
                LIMIT ?
                """,
                (limit,)
            ).fetchall()
        ]

    result = entry_orders + target_orders
    result.sort(
        key=lambda x: x.get("created_at") or "",
        reverse=True
    )

    return result[:limit]

def list_dashboard_positions():
    """Return all strategy trades with their entry order details."""

    with connection() as c:

        rows = c.execute(
            """
            SELECT
                st.*,
                o.broker_order_id AS entry_broker_order_id,
                o.broker_status AS entry_order_status,
                o.filled_quantity AS entry_filled_quantity,
                o.average_price AS entry_average_price,
                o.limit_price AS entry_limit_price
            FROM strategy_trades st
            LEFT JOIN orders o
                ON o.order_unique_identifier = st.entry_order_id
            ORDER BY st.created_at DESC
            """
        ).fetchall()

    positions = []

    for row in rows:
        position = dict(row)

        status = str(position.get("status") or "").upper()

        position["is_open"] = (
            int(position.get("remaining_quantity") or 0) > 0
            and status not in ("CLOSED", "ABORTED")
        )

        positions.append(position)

    return positions

def get_dashboard_history():
    return {
        "orders": list_dashboard_orders(),
        "positions": list_dashboard_positions()
    }
