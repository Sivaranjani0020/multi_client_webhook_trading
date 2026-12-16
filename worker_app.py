"""worker_app.py"""
"""
This is the first file that runs when we start the application.

Its responsibilities:
- Start the Flask server.
- Display the XTS login webpage.
- Receive POST requests at /webhook.
- Validate incoming JSON and webhook secret.
- Check unique alert IDs.
- Send valid alerts to order_engine.py.
- Return processing results.
- Provide /health, /state and /alerts endpoints.
- Handle XTS login requests and login history.
"""

from flask import Flask, request, jsonify, render_template
from config import (
    WEBHOOK_SECRET,
    HOST,
    PORT,
    XTS_CLIENT_ID
)

from database import (
    init_db,
    claim_alert,
    update_alert,
    get_state,
    list_recent_alerts,
    save_xts_login,
    get_latest_xts_login,
    get_active_strategy_trade,
    get_latest_strategy_trade,
    list_target_orders,
    list_orders_for_alert,
    list_dashboard_orders,
    list_dashboard_positions
)
from services.order_engine import (
    process_alert,
    get_xts_service,
    startup_safety_check,
    start_target_monitor,
    prepare_trading_resources,
    _broker_net_quantity
)

from logger_config import get_logger
from ic_logger import ic_webhook, ic_error
import uuid

logger = get_logger(__name__)

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 32 * 1024

init_db()

startup_safety_check()

MASTER_READY = prepare_trading_resources()

start_target_monitor()


# --------------------------------------------------
# HOME - LOGIN WEBPAGE
# --------------------------------------------------

# @app.get("/")
# def home():
#     return render_template(
#         "login.html",
#         client_code=XTS_CLIENT_ID
#     )


# --------------------------------------------------
# HEALTH
# --------------------------------------------------

@app.get("/health")
def health():
    return jsonify({"status": "ok"})


# # --------------------------------------------------
# # XTS LOGIN
# # --------------------------------------------------
#
# @app.post("/api/xts-login")
# def xts_login():
#
#     try:
#
#         logger.info("XTS login requested from webpage")
#
#         xts = get_xts_service()
#
#         result = xts.login_with_status()
#
#         market_status = result["market_status"]
#         interactive_status = result["interactive_status"]
#         overall_status = result["overall_status"]
#
#         market_message = result.get("market_message")
#         interactive_message = result.get("interactive_message")
#
#         save_xts_login(
#             client_code=XTS_CLIENT_ID or "NOT_CONFIGURED",
#             market_status=market_status,
#             interactive_status=interactive_status,
#             market_message=market_message,
#             interactive_message=interactive_message
#         )
#
#         if overall_status == "SUCCESS":
#
#             logger.info("XTS login completed successfully")
#
#         else:
#
#             logger.warning(
#                 "XTS login incomplete | Market=%s | Interactive=%s",
#                 market_status,
#                 interactive_status
#             )
#
#         return jsonify({
#             "status": overall_status,
#             "client_code": XTS_CLIENT_ID,
#             "market_status": market_status,
#             "interactive_status": interactive_status,
#             "market_message": market_message,
#             "interactive_message": interactive_message
#         }), 200
#
#     except Exception as exc:
#
#         logger.exception("XTS webpage login failed")
#
#         ic_error(
#             "webpage XTS login failed",
#             type(exc).__name__
#         )
#
#         return jsonify({
#             "status": "FAILED",
#             "message": "Unable to complete XTS login. Check application logs."
#         }), 500
#
#
# # --------------------------------------------------
# # LATEST XTS LOGIN STATUS
# # --------------------------------------------------
#
# @app.get("/api/xts-login-status")
# def xts_login_status():
#
#     latest = get_latest_xts_login()
#
#     if not latest:
#
#         return jsonify({
#             "status": "NO_HISTORY",
#             "message": "No XTS login attempts found."
#         })
#
#     return jsonify(latest)


# --------------------------------------------------
# WEBHOOK AUTHORIZATION
# --------------------------------------------------

def authorized(data):

    supplied = (
        request.headers.get("X-Webhook-Secret")
        or data.get("secret")
    )

    return bool(
        WEBHOOK_SECRET
        and WEBHOOK_SECRET != "CHANGE_THIS_LONG_RANDOM_SECRET"
        and supplied == WEBHOOK_SECRET
    )


def authorized_admin():
    supplied = request.headers.get("X-Webhook-Secret")
    return bool(
        WEBHOOK_SECRET
        and WEBHOOK_SECRET != "CHANGE_THIS_LONG_RANDOM_SECRET"
        and supplied == WEBHOOK_SECRET
    )


# --------------------------------------------------
# TRADINGVIEW WEBHOOK
# --------------------------------------------------

@app.post("/webhook")
def receive_webhook():

    data = request.get_json(silent=True)

    if not isinstance(data, dict):

        return jsonify({
            "status": "error",
            "message": "Request body must be a JSON object"
        }), 400

    if not authorized(data):

        logger.warning(
            "Webhook rejected: invalid/missing shared secret"
        )

        return jsonify({
            "status": "error",
            "message": "Unauthorized"
        }), 401

    alert_id = (
            str(data.get("alert_id") or "").strip()
            or f"auto-{uuid.uuid4().hex}"
    )
    raw_signal = data.get("signal")
    stop_hit = isinstance(raw_signal, str) and raw_signal.strip().upper() == "STOP_HIT"

    if stop_hit:
        signal = "STOP_HIT"
    else:
        try:
            signal = int(raw_signal)
        except (TypeError, ValueError):
            return jsonify({
                "status": "error",
                "message": "signal must be 1 (BUY) or STOP_HIT"
            }), 400

    symbol = str(data.get("symbol", "NIFTY")).strip().upper()
    option_type = str(data.get("option_type") or "").strip().upper()

    if len(alert_id) > 128:
        return jsonify({
            "status": "error",
            "message": "alert_id must be <=128 characters"
        }), 400

    if signal not in (1, "STOP_HIT"):
        return jsonify({
            "status": "error",
            "message": "signal must be 1 (BUY) or STOP_HIT"
        }), 400

    if symbol != "NIFTY":

        return jsonify({
            "status": "error",
            "message": "Only NIFTY is supported"
        }), 400

    if not stop_hit and option_type not in ("CE", "PE"):
        return jsonify({
            "status": "error",
            "message": "option_type must be CE or PE for BUY alerts"
        }), 400

    if not claim_alert(
        alert_id,
        signal,
        symbol,
        option_type or "N/A"
    ):

        logger.warning(
            "Duplicate alert ignored | alert_id=%s",
            alert_id
        )

        ic_webhook("duplicate alert", alert_id)

        return jsonify({
            "status": "duplicate",
            "alert_id": alert_id,
            "message": "This alert_id was already received; no order was sent."
        }), 200

    logger.info(
        "Webhook received | alert_id=%s signal=%s symbol=%s option_type=%s",
        alert_id,
        signal,
        symbol,
        option_type
    )

    ic_webhook(
        "received",
        alert_id,
        signal,
        symbol,
        option_type or None
    )

    try:

        result = process_alert({
            "alert_id": alert_id,
            "signal": signal,
            "symbol": symbol,
            "option_type": option_type or None
        })

        return jsonify({
            "alert_id": alert_id,
            **result
        }), 200

    except Exception as exc:

        logger.exception(
            "Alert processing failed | alert_id=%s | type=%s",
            alert_id,
            type(exc).__name__
        )

        ic_error(
            "webhook failed",
            alert_id,
            type(exc).__name__
        )

        return jsonify({
            "status": "error",
            "alert_id": alert_id,
            "message": str(exc)
        }), 500


# --------------------------------------------------
# TRADING STATE
# --------------------------------------------------

@app.get("/state")
def state():

    if not authorized_admin():

        return jsonify({
            "status": "error",
            "message": "Unauthorized"
        }), 401

    return jsonify(get_state())


# --------------------------------------------------
# RECENT ALERTS
# --------------------------------------------------

@app.get("/alerts")
def alerts():

    if not authorized_admin():

        return jsonify({
            "status": "error",
            "message": "Unauthorized"
        }), 401

    return jsonify(list_recent_alerts())


# --------------------------------------------------
# PRIVATE LOCAL WORKER API (called only by the manager process)
# --------------------------------------------------

import os
from config import XTS_CLIENT_ID, ENTRY_LOT_COUNT, TARGET_POINTS, LIVE_TRADING_ENABLED


def _internal_authorized():
    return bool(os.getenv("WORKER_INTERNAL_SECRET")) and request.headers.get("X-Worker-Secret") == os.getenv("WORKER_INTERNAL_SECRET")


@app.get("/internal/readiness")
def internal_readiness():
    if not _internal_authorized():
        return jsonify({"status": "error", "message": "Unauthorized"}), 401
    service=get_xts_service()
    return jsonify({"status":"ok", "interactive_login":bool(service.interactive), "market_login":bool(service.market), "master_ready":bool(MASTER_READY), "trading_state":get_state()})


@app.get("/internal/status")
def internal_status():
    if not _internal_authorized():
        return jsonify({"status": "error", "message": "Unauthorized"}), 401
    active_trade = get_active_strategy_trade()
    trade = get_latest_strategy_trade()
    current_state = get_state()
    result = {
        "status": "ok", "client_code": XTS_CLIENT_ID,
        "state": current_state, "active_trade": active_trade,
        "latest_trade": trade,
        "quantity_lots": ENTRY_LOT_COUNT, "target_points": TARGET_POINTS[0],
        "live_trading_enabled": LIVE_TRADING_ENABLED,
        "market_login": bool(get_xts_service().market),
        "interactive_login": bool(get_xts_service().interactive),
        "master_ready": bool(MASTER_READY),
        "pnl": None, "realized_pnl": None, "unrealized_pnl": None,
        "ltp": None, "broker_net_quantity": None
    }
    if trade and trade.get("average_entry_price"):
        try:
            entry_price=float(trade["average_entry_price"])
            realized=0.0
            pnl_complete=True
            targets=list_target_orders(trade["trade_id"])
            for target in targets:
                filled=int(target.get("filled_quantity") or 0)
                if filled:
                    avg=target.get("average_price")
                    if avg is None:
                        pnl_complete=False
                    else:
                        realized+=(float(avg)-entry_price)*filled
            stop_alert_id=trade.get("stop_alert_id")
            if stop_alert_id:
                for order in list_orders_for_alert(stop_alert_id):
                    if order.get("leg")=="STOP_EXIT":
                        filled=int(order.get("filled_quantity") or 0)
                        if filled:
                            avg=order.get("average_price")
                            if avg is None: pnl_complete=False
                            else: realized+=(float(avg)-entry_price)*filled
            broker_qty=0 if trade.get("status")=="CLOSED" else _broker_net_quantity(
                {"instrument_id":trade["instrument_id"],"exchange_segment":trade["exchange_segment"]},
                trade["product_type"]
            )
            result["broker_net_quantity"]=broker_qty
            result["realized_pnl"]=round(realized,2) if pnl_complete else None
            if trade.get("status")!="CLOSED":
                quote=get_xts_service().option_quote(trade["instrument_id"])
                result["ltp"]=quote["ltp"]
                if broker_qty is None: pnl_complete=False
                else:
                    unrealized=(float(quote["ltp"])-entry_price)*int(broker_qty)
                    result["unrealized_pnl"]=round(unrealized,2)
                    result["ltp"]=quote["ltp"]
            else:
                result["unrealized_pnl"]=0.0
            if pnl_complete:
                result["pnl"]=round(realized+(result["unrealized_pnl"] or 0.0),2)
        except Exception as exc:
            result["pnl_error"] = type(exc).__name__
    return jsonify(result)


# --------------------------------------------------
# INTERNAL DASHBOARD HISTORY
# --------------------------------------------------


@app.get("/internal/history")
def internal_history():

    if not _internal_authorized():
        return jsonify({
            "status": "error",
            "message": "Unauthorized"
        }), 401

    try:
        xts = get_xts_service()

        orders = list_dashboard_orders()
        positions = list_dashboard_positions()

        for position in positions:

            position["ltp"] = None
            position["unrealized_pnl"] = None
            position["broker_net_quantity"] = None
            position["expected_quantity"] = int(
                position.get("remaining_quantity") or 0
            )
            position["dashboard_status"] = "UNAVAILABLE"
            position["selectable"] = False

            db_status = str(
                position.get("status") or ""
            ).upper()

            if db_status in ("CLOSED", "ABORTED"):
                position["dashboard_status"] = db_status
                continue

            try:
                broker_qty = _broker_net_quantity(
                    {
                        "instrument_id": position["instrument_id"],
                        "exchange_segment": position["exchange_segment"]
                    },
                    position["product_type"]
                )

                position["broker_net_quantity"] = broker_qty

                if broker_qty is None:
                    position["dashboard_status"] = "UNAVAILABLE"
                    continue

                broker_qty = int(broker_qty)
                expected_qty = position["expected_quantity"]

                if broker_qty == 0:
                    position["dashboard_status"] = "CLOSED"
                    position["broker_status"] = "POSITION_FLAT"
                    position["is_open"] = False
                    continue

                if broker_qty != expected_qty:
                    position["dashboard_status"] = (
                        "RECONCILIATION_REQUIRED"
                    )
                    position["is_open"] = False
                    continue

                if expected_qty <= 0:
                    position["dashboard_status"] = (
                        "RECONCILIATION_REQUIRED"
                    )
                    position["is_open"] = False
                    continue

                position["dashboard_status"] = "OPEN"
                position["is_open"] = True
                position["selectable"] = True

                quote = xts.option_quote(
                    position["instrument_id"]
                )

                ltp = float(quote["ltp"])
                entry_price = float(
                    position.get("average_entry_price") or 0
                )

                position["ltp"] = ltp
                position["unrealized_pnl"] = round(
                    (ltp - entry_price) * broker_qty,
                    2
                )

            except Exception as exc:
                logger.exception(
                    "Dashboard position retrieval failed | trade_id=%s",
                    position.get("trade_id")
                )

                position["dashboard_status"] = "UNAVAILABLE"
                position["selectable"] = False
                position["market_data_error"] = type(exc).__name__

        return jsonify({
            "status": "ok",
            "client_code": XTS_CLIENT_ID,
            "orders": orders,
            "positions": positions
        })

    except Exception as exc:

        logger.exception("Dashboard history retrieval failed")

        return jsonify({
            "status": "error",
            "message": type(exc).__name__
        }), 500


@app.post("/internal/squareoff")
def internal_squareoff():
    if not _internal_authorized():
        return jsonify({"status": "error", "message": "Unauthorized"}), 401
    data = request.get_json(silent=True) or {}
    event_id = str(data.get("alert_id") or ("dashboard-stop-" + uuid.uuid4().hex))
    try:
        if not claim_alert(event_id, "STOP_HIT", "NIFTY", "N/A"):
            return jsonify({"status": "duplicate", "alert_id": event_id}), 200
        result = process_alert({"alert_id": event_id, "signal": "STOP_HIT", "symbol": "NIFTY", "option_type": None})
        return jsonify({"alert_id": event_id, **result})
    except Exception as exc:
        logger.exception("Dashboard square-off failed | alert_id=%s", event_id)
        return jsonify({"status": "error", "alert_id": event_id, "message": str(exc)}), 500


@app.post("/internal/shutdown")
def internal_shutdown():
    if not _internal_authorized():
        return jsonify({"status": "error", "message": "Unauthorized"}), 401
    import os, threading, time
    def stop_process():
        time.sleep(0.25)
        os._exit(0)
    threading.Thread(target=stop_process, daemon=True).start()
    return jsonify({"status": "shutting_down"})


@app.post("/internal/login")
def internal_login():
    if not _internal_authorized():
        return jsonify({"status": "error", "message": "Unauthorized"}), 401
    global MASTER_READY
    try:
        login_result = get_xts_service().login_with_status(force=False)
        if login_result.get("overall_status") == "SUCCESS":
            MASTER_READY = prepare_trading_resources()
            prepared = MASTER_READY
            return jsonify({"status": "success" if prepared else "failed", "login": login_result, "master_ready": bool(prepared)})
        return jsonify({"status": "failed", "login": login_result, "master_ready": False}), 503
    except Exception as exc:
        logger.exception("Worker login failed")
        return jsonify({"status": "failed", "message": type(exc).__name__}), 500


# --------------------------------------------------
# START APPLICATION
# --------------------------------------------------

if __name__ == "__main__":

    logger.info(
        "Starting webhook server on %s:%s",
        HOST,
        PORT
    )

    from waitress import serve
    serve(app, host=HOST, port=PORT, threads=8)
