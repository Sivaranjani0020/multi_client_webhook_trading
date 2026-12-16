"""order_engine.py"""
"""This is the most important file in the project.

It decides what to do based on:
- Incoming signal.
- CE or PE.
- Existing position.
- Broker order status."""
import json
import math
import threading
import time
from datetime import datetime
from config import (
    LIVE_TRADING_ENABLED,
    MOCK_REJECTED_ENTRY_AS_FILLED,
    MOCK_ENTRY_FILL_PRICE,
    XTS_PRODUCT_TYPE,
    MARKETABLE_LIMIT_BUFFER,
    ORDER_POLL_SECONDS,
    ORDER_WAIT_SECONDS,
    XTS_CLIENT_ID,

)
from database import (get_state, set_state, update_alert, log_event, save_order,
                      update_order)
from services.instrument_manager import (
    load_master,
    find_nifty_contract,
    find_nearest_nifty_future,
    calculate_nifty_option_strike,
)
from xts.client import XTSService, safe_response
from logger_config import get_logger
from ic_logger import (
    ic_alert, ic_state, ic_order, ic_execution, ic_error,
    ic_ltp, ic_instrument
)

logger = get_logger(__name__)
_PROCESS_LOCK = threading.Lock()
_XTS = XTSService()
def get_xts_service():
    return _XTS
_MASTER = None
_MASTER_DATE = None
def _audit(alert_id, event, **details):
    """Write a structured audit event without interrupting trading logic."""
    try:
        log_event(alert_id, event, details)
    except Exception:
        logger.exception(
            "AUDIT LOG FAILURE | alert_id=%s | event=%s",
            alert_id,
            event
        )
def _audit_completion(alert_id, process_started, outcome, **details):
    duration_ms = round(
        (time.monotonic() - process_started) * 1000,
        2
    )

    _audit(
        alert_id,
        "ALERT_PROCESSING_COMPLETED",
        final_outcome=outcome,
        processing_duration_ms=duration_ms,
        **details
    )

    logger.info(
        "Alert processing completed | alert_id=%s | outcome=%s | duration_ms=%s",
        alert_id,
        outcome,
        duration_ms
    )
class OrderUncertain(RuntimeError):
    pass

def round_to_tick(price, tick, side):
    units = price / tick
    if side == "BUY":
        rounded = math.ceil(units - 1e-10) * tick
    else:
        rounded = math.floor(units + 1e-10) * tick
    return round(rounded, 8)

def _get_master():
    global _MASTER, _MASTER_DATE
    _XTS.login()
    today = _trading_date()
    if _MASTER is None or _MASTER_DATE != today:
        _MASTER = load_master(_XTS.market)
        _MASTER_DATE = today
    return _MASTER


def prepare_trading_resources():
    """Authenticate XTS and prepare today's instrument master at startup."""
    try:
        master = _get_master()

        logger.info(
            "Startup preparation completed | Instrument master rows=%s",
            len(master)
        )
        return True

    except Exception:
        logger.exception(
            "Startup XTS preparation failed. "
            "Webhook processing will retry when required."
        )
        return False

def _marketable_price(alert_id, contract, side, quote=None):
    if quote is None:
        quote = _XTS.option_quote(contract["instrument_id"])

    ltp = quote["ltp"]
    reference = quote["best_ask"] if side == "BUY" else quote["best_bid"]

    if reference is None:
        reference = ltp
        logger.warning(
            "Best %s unavailable; using LTP plus/minus configured buffer",
            "ask" if side == "BUY" else "bid"
        )

    raw = (
        reference + MARKETABLE_LIMIT_BUFFER
        if side == "BUY"
        else reference - MARKETABLE_LIMIT_BUFFER
    )

    if raw <= 0:
        raise RuntimeError("Calculated marketable limit price is not positive")

    price = round(raw, 1)

    _audit(
        alert_id,
        "ORDER_PRICE_CALCULATED",
        side=side,
        instrument_id=contract["instrument_id"],
        ltp=ltp,
        best_bid=quote["best_bid"],
        best_ask=quote["best_ask"],
        reference_price=reference,
        configured_buffer=MARKETABLE_LIMIT_BUFFER,
        raw_limit_price=raw,
        tick_size=contract["tick_size"],
        final_limit_price=price,
    )

    ic_order(
        "price_calculated",
        alert_id,
        "instrument", contract["instrument_id"],
        "side", side,
        "ltp", ltp,
        "reference", reference,
        "buffer", MARKETABLE_LIMIT_BUFFER,
        "final_limit_price", price
    )

    logger.info(
        "Option quote | LTP=%s bid=%s ask=%s side=%s limit=%s",
        ltp, quote["best_bid"], quote["best_ask"], side, price
    )

    return price

def _extract_order_detail(response):
    if not isinstance(response, dict):
        return None, "UNKNOWN", 0
    candidates = []
    def walk(obj):
        if isinstance(obj, dict):
            candidates.append(obj)
            for value in obj.values():
                walk(value)
        elif isinstance(obj, list):
            for value in obj:
                walk(value)
    walk(response)
    # XTS order-history responses may contain a sequence of status records;
    # inspect the last nested record first, then fall back to the response root.
    for obj in reversed(candidates):
        oid = next((obj.get(k) for k in ("AppOrderID","AppOrderId","OrderID","orderID","appOrderID") if obj.get(k)), None)
        status = next((obj.get(k) for k in ("OrderStatus","orderStatus","Status","status","OrderStatusDescription") if obj.get(k) is not None), None)
        filled = next((obj.get(k) for k in ("CumulativeQuantity","FilledQuantity","filledQuantity","OrderExecutedQuantity") if obj.get(k) is not None), 0)
        if oid or status:
            try:
                filled = int(float(filled or 0))
            except (TypeError, ValueError):
                filled = 0
            return str(oid) if oid else None, str(status or "UNKNOWN"), filled
    return None, "UNKNOWN", 0
def _extract_order_extras(response):
    """Extract optional execution and rejection details from XTS responses."""
    candidates = []

    def walk(obj):
        if isinstance(obj, dict):
            candidates.append(obj)
            for value in obj.values():
                walk(value)
        elif isinstance(obj, list):
            for value in obj:
                walk(value)

    walk(response)

    rejection_reason = None
    average_price = None
    execution_time = None

    for obj in reversed(candidates):
        if rejection_reason is None:
            for key in (
                "CancelRejectReason",
                "RejectReason",
                "RejectionReason",
                "rejectReason",
                "Reason"
            ):
                if obj.get(key):
                    rejection_reason = str(obj[key])
                    break

        if average_price is None:
            for key in (
                "OrderAverageTradedPrice",
                "AverageTradedPrice",
                "AvgTradedPrice",
                "averagePrice"
            ):
                if obj.get(key) not in (None, ""):
                    average_price = obj[key]
                    break

        if execution_time is None:
            for key in (
                "OrderGeneratedDateTime",
                "ExchangeTransactTime",
                "LastUpdateDateTime",
                "ExecutionTime"
            ):
                if obj.get(key):
                    execution_time = str(obj[key])
                    break

    return rejection_reason, average_price, execution_time

def _submit_and_wait(alert_id, leg, side, contract, quantity, quote=None):
    if not LIVE_TRADING_ENABLED:
        raise RuntimeError(
            "LIVE_TRADING_ENABLED is false. "
            "Live order submission is disabled."
        )

    if quantity <= 0:
        raise ValueError("Order quantity must be positive")

    price = _marketable_price(
        alert_id, contract, side, quote=quote
    )

    unique = "WA" + __import__("hashlib").sha256(
        f"{alert_id}:{leg}".encode()
    ).hexdigest()[:18]

    _audit(
        alert_id,
        "ORDER_SUBMISSION_PREPARED",
        leg=leg,
        side=side,
        instrument_id=contract["instrument_id"],
        exchange_segment=contract["exchange_segment"],
        quantity=quantity,
        limit_price=price,
        product_type=XTS_PRODUCT_TYPE,
        order_type="LIMIT",
        time_in_force="DAY",
        order_unique_identifier=unique
    )

    # Persist intent before contacting the broker.
    save_order(
        alert_id=alert_id,
        leg=leg,
        side=side,
        instrument_id=contract["instrument_id"],
        exchange_segment=contract["exchange_segment"],
        quantity=quantity,
        limit_price=price,
        order_unique_identifier=unique,
        broker_status="SUBMITTING"
    )

    logger.info(
        "Submitting XTS LIMIT %s | instrument=%s qty=%s price=%s uid=%s",
        side, contract["instrument_id"], quantity, price, unique
    )

    ic_order(
        "submit", alert_id, leg, side,
        contract["instrument_id"], quantity, price, unique
    )

    _audit(
        alert_id,
        "BROKER_SUBMISSION_STARTED",
        leg=leg,
        side=side,
        quantity=quantity,
        limit_price=price,
        order_unique_identifier=unique
    )

    try:
        response = _XTS.interactive.place_order(
            exchangeSegment=contract["exchange_segment"],
            exchangeInstrumentID=int(contract["instrument_id"]),
            productType=XTS_PRODUCT_TYPE,
            orderType="LIMIT",
            orderSide=side,
            timeInForce="DAY",
            disclosedQuantity=0,
            orderQuantity=int(quantity),
            limitPrice=float(price),
            stopPrice=0,
            orderUniqueIdentifier=unique,
            apiOrderSource="WEBAPI",
            clientID=XTS_CLIENT_ID or None
        )

    except Exception as exc:
        update_order(
            unique,
            broker_status="UNKNOWN",
            response_json=json.dumps({
                "exception": type(exc).__name__
            })
        )

        _audit(
            alert_id,
            "BROKER_SUBMISSION_EXCEPTION",
            exception_type=type(exc).__name__,
            error=str(exc),
            outcome="UNKNOWN",
            order_unique_identifier=unique
        )

        raise OrderUncertain(
            f"Order submission raised {type(exc).__name__}; "
            "broker outcome is unknown. Do not retry automatically."
        ) from exc

    oid, initial_status, initial_filled = _extract_order_detail(response)

    rejection_reason, average_price, execution_time = (
        _extract_order_extras(response)
    )

    update_order(
        unique,
        broker_order_id=oid,
        broker_status=initial_status,
        filled_quantity=initial_filled,
        average_price=average_price,
        execution_time=execution_time,
        response_json=json.dumps(
            safe_response(response),
            default=str
        )
    )

    _audit(
        alert_id,
        "BROKER_INITIAL_RESPONSE",
        broker_order_id=oid,
        broker_status=initial_status,
        filled_quantity=initial_filled,
        rejection_reason=rejection_reason,
        response=safe_response(response)
    )

    if isinstance(response, dict) and response.get("type") == "error":
        _audit(
            alert_id,
            "BROKER_RESPONSE_ERROR",
            broker_order_id=oid,
            response=safe_response(response),
            outcome="UNKNOWN"
        )

        raise OrderUncertain(
            "XTS returned an error after order submission; "
            "verify broker order book before retrying."
        )

    if not oid:
        _audit(
            alert_id,
            "BROKER_ORDER_ID_MISSING",
            response=safe_response(response),
            outcome="UNKNOWN"
        )

        raise OrderUncertain(
            "XTS response did not contain an AppOrderID. "
            "Do not retry automatically."
        )

    _audit(
        alert_id,
        "ORDER_TRACKING_STARTED",
        broker_order_id=oid,
        initial_status=initial_status,
        initial_filled_quantity=initial_filled,
        polling_interval_seconds=ORDER_POLL_SECONDS,
        maximum_wait_seconds=ORDER_WAIT_SECONDS
    )

    deadline = time.monotonic() + ORDER_WAIT_SECONDS
    last_status = initial_status
    last_filled = initial_filled
    previous_status = initial_status
    previous_filled = initial_filled

    while time.monotonic() < deadline:
        try:
            history = _XTS.order_history(oid)

        except Exception as exc:
            update_order(unique, broker_status="UNKNOWN")

            _audit(
                alert_id,
                "ORDER_HISTORY_LOOKUP_FAILED",
                broker_order_id=oid,
                exception_type=type(exc).__name__,
                error=str(exc),
                last_known_status=last_status,
                last_known_filled_quantity=last_filled
            )

            raise OrderUncertain(
                f"Order {oid} was submitted but order-history lookup "
                f"failed ({type(exc).__name__}); verify broker order book."
            ) from exc

        _, status, filled = _extract_order_detail(history)

        rejection_reason, average_price, execution_time = (
            _extract_order_extras(history)
        )

        if status != "UNKNOWN":
            last_status = status

        last_filled = max(last_filled, filled)

        update_order(
            unique,
            broker_status=last_status,
            filled_quantity=last_filled,
            average_price=average_price,
            execution_time=execution_time,
            response_json=json.dumps(
                safe_response(history),
                default=str
            )
        )

        if (
            status != "UNKNOWN"
            and (
                status != previous_status
                or last_filled != previous_filled
            )
        ):
            _audit(
                alert_id,
                "ORDER_STATUS_UPDATED",
                broker_order_id=oid,
                previous_status=previous_status,
                current_status=status,
                previous_filled_quantity=previous_filled,
                current_filled_quantity=last_filled,
                requested_quantity=quantity,
                rejection_reason=rejection_reason,
                average_price=average_price,
                execution_time=execution_time
            )

            previous_status = status
            previous_filled = last_filled

        normalized = last_status.replace(
            "_", ""
        ).replace(" ", "").lower()

        # Normal real broker fill.
        if normalized in {
            "filled", "fullyfilled", "executed",
            "complete", "completed"
        } or last_filled >= quantity:

            if last_filled <= 0:
                last_filled = quantity

            _audit(
                alert_id,
                "ORDER_FILLED",
                broker_order_id=oid,
                final_status=last_status,
                requested_quantity=quantity,
                filled_quantity=last_filled,
                average_price=average_price,
                execution_time=execution_time,
                limit_price=price
            )

            logger.info(
                "Order fully filled | order_id=%s qty=%s",
                oid, last_filled
            )

            ic_execution(
                alert_id, leg, oid,
                last_status, last_filled, quantity
            )

            return {
                "order_id": oid,
                "filled_quantity": last_filled,
                "status": "FILLED",
                "price": price,
                "average_price": average_price,
                "execution_time": execution_time
            }

        # Confirmed rejected/cancelled/expired order.
        if normalized in {
            "rejected", "cancelled", "canceled", "expired"
        }:

            _audit(
                alert_id,
                "ORDER_TERMINATED",
                broker_order_id=oid,
                final_status=last_status,
                requested_quantity=quantity,
                filled_quantity=last_filled,
                rejection_reason=rejection_reason,
                average_price=average_price,
                execution_time=execution_time
            )

            # Simulate ONLY a completely rejected BUY entry.
            if (
                leg == "ENTRY"
                and side.upper() == "BUY"
                and normalized == "rejected"
                and last_filled == 0
                and MOCK_REJECTED_ENTRY_AS_FILLED
            ):
                mock_order_id = f"MOCK-ENTRY-{oid}"
                mock_execution_time = datetime.now().isoformat()

                update_order(
                    unique,
                    broker_order_id=mock_order_id,
                    broker_status="MOCK_FILLED",
                    filled_quantity=quantity,
                    average_price=price,
                    execution_time=mock_execution_time,
                    response_json=json.dumps({
                        "mode": "MOCK",
                        "reason": "Aetram confirmed BUY rejection",
                        "real_broker_order_id": oid,
                        "simulated_fill_price": price,
                        "simulated_filled_quantity": quantity,
                    })
                )

                _audit(
                    alert_id,
                    "MOCK_ENTRY_FILL_APPLIED",
                    real_broker_order_id=oid,
                    simulated_order_id=mock_order_id,
                    simulated_price=price,
                    simulated_quantity=quantity,
                    simulated_status="MOCK_FILLED"
                )

                logger.warning(
                    "MOCK ENTRY FILLED | Aetram rejected BUY | "
                    "entry_price=%s quantity=%s",
                    price,
                    quantity
                )

                ic_execution(
                    alert_id,
                    leg,
                    mock_order_id,
                    "MOCK_FILLED",
                    quantity,
                    quantity
                )

                return {
                    "order_id": mock_order_id,
                    "filled_quantity": quantity,
                    "status": "MOCK_FILLED",
                    "price": price,
                    "average_price": price,
                    "execution_time": mock_execution_time,
                    "mock": True,
                }

            raise RuntimeError(
                f"Broker order ended with status {last_status}; "
                f"filled={last_filled}/{quantity}; "
                f"reason={rejection_reason}"
            )

        time.sleep(ORDER_POLL_SECONDS)

    update_order(
        unique,
        broker_status="UNKNOWN",
        filled_quantity=last_filled
    )

    _audit(
        alert_id,
        "ORDER_WAIT_TIMEOUT",
        broker_order_id=oid,
        last_known_status=last_status,
        requested_quantity=quantity,
        last_known_filled_quantity=last_filled,
        wait_seconds=ORDER_WAIT_SECONDS,
        outcome="RECONCILIATION_REQUIRED"
    )

    raise OrderUncertain(
        f"Order {oid} did not reach a confirmed terminal fill "
        f"within {ORDER_WAIT_SECONDS}s "
        f"(last status={last_status}, "
        f"filled={last_filled}/{quantity}). "
        "Manual broker reconciliation required."
    )

# =====================================================================
# MULTI-CLIENT STRATEGY: ONE ENTRY PER IST TRADING DAY + ONE CONFIGURED TARGET
# =====================================================================

from datetime import date
from zoneinfo import ZoneInfo
import hashlib
from config import TIMEZONE, ENTRY_LOT_COUNT, TARGET_POINTS
import database as strategy_db


class OrderTerminated(RuntimeError):
    """An order reached a broker terminal state without a full fill."""


def _trading_date():
    return datetime.now(ZoneInfo(TIMEZONE)).date().isoformat()


def _normal_status(value):
    return str(value or "UNKNOWN").replace("_", "").replace(" ", "").lower()


def _is_terminal_status(value):
    return _normal_status(value) in {
        "filled", "fullyfilled", "executed", "complete", "completed",
        "rejected", "cancelled", "canceled", "expired"
    }


def _is_filled_status(value):
    return _normal_status(value) in {
        "filled", "fullyfilled", "executed", "complete", "completed"
    }



def _extract_net_quantity(response, instrument_id, product_type=None):
    """Return broker net quantity, or None when response is ambiguous."""

    if not isinstance(response, dict) or response.get("type") != "success":
        return None

    result = response.get("result")

    if isinstance(result, str):
        try:
            result = json.loads(result)
        except json.JSONDecodeError:
            return None

    if not isinstance(result, dict):
        return None

    position_list = result.get("positionList")

    if not isinstance(position_list, list):
        return None

    matching = []

    for row in position_list:
        if not isinstance(row, dict):
            continue

        token = row.get("ExchangeInstrumentId")

        if token is None:
            token = row.get("ExchangeInstrumentID")

        try:
            if int(token) != int(instrument_id):
                continue
        except (TypeError, ValueError):
            continue

        row_product = str(row.get("ProductType") or "").upper()

        if product_type and row_product != str(product_type).upper():
            continue

        matching.append(row)

    if not matching:
        return 0

    total = 0

    for row in matching:
        raw_qty = row.get("Quantity")

        if raw_qty is None:
            return None

        try:
            total += int(float(raw_qty))
        except (TypeError, ValueError):
            return None

    return total



def _broker_net_quantity(contract, product_type):
    response = _XTS.net_positions()
    quantity = _extract_net_quantity(
        response, contract["instrument_id"], product_type
    )
    _audit(
        None,
        "BROKER_POSITION_RECONCILIATION",
        instrument_id=contract["instrument_id"],
        product_type=product_type,
        net_quantity=quantity,
        response=safe_response(response)
    )
    ic_execution(
        "broker_position_checked",
        "instrument_id", contract["instrument_id"],
        "product_type", product_type,
        "net_quantity", quantity
    )
    return quantity


def _average_price_from_broker(order_id, initial_response=None):
    """Read the average fill price for this exact order, never another trade."""
    order_specific_responses = []
    if initial_response is not None:
        order_specific_responses.append(initial_response)

    try:
        order_specific_responses.append(_XTS.order_history(order_id))
    except Exception:
        logger.exception(
            "Unable to read order history for average price | order_id=%s",
            order_id
        )

    # The placement response and order-history response refer to this order.
    for response in order_specific_responses:
        _, average, execution_time = _extract_order_extras(response)
        try:
            value = float(average)
            if value > 0:
                return value, execution_time
        except (TypeError, ValueError):
            pass

    # A trade book contains many orders. Only inspect rows whose order ID
    # matches the entry being reconciled; never use another order's price.
    try:
        trade_book = _XTS.trade_book()
    except Exception:
        logger.exception(
            "Unable to read trade book for average price | order_id=%s",
            order_id
        )
        return None, None

    rows = []
    stack = [trade_book]
    while stack:
        obj = stack.pop()
        if isinstance(obj, dict):
            rows.append(obj)
            stack.extend(obj.values())
        elif isinstance(obj, list):
            stack.extend(obj)

    order_id_keys = (
        "AppOrderID", "AppOrderId", "OrderID", "orderID", "appOrderID"
    )
    average_keys = (
        "OrderAverageTradedPrice", "AverageTradedPrice", "AvgTradedPrice",
        "averagePrice"
    )
    price_keys = ("TradePrice", "TradedPrice", "price")
    quantity_keys = (
        "LastTradedQuantity", "TradeQuantity", "TradedQuantity",
        "FillQuantity", "Quantity", "quantity"
    )

    matching_rows = []
    for row in rows:
        row_order_id = next(
            (row.get(key) for key in order_id_keys if row.get(key) not in (None, "")),
            None
        )
        if row_order_id is not None and str(row_order_id) == str(order_id):
            matching_rows.append(row)

    # Prefer a broker-provided average on a matching row.
    for row in matching_rows:
        for key in average_keys:
            try:
                value = float(row.get(key))
                if value > 0:
                    execution_time = next(
                        (str(row[key]) for key in (
                            "OrderGeneratedDateTime", "ExchangeTransactTime",
                            "LastUpdateDateTime", "ExecutionTime"
                        ) if row.get(key)),
                        None
                    )
                    return value, execution_time
            except (TypeError, ValueError):
                continue

    # If the trade book returns individual fills instead of an average,
    # calculate a quantity-weighted average using matching fills only.
    weighted_value = 0.0
    total_quantity = 0
    execution_time = None
    for row in matching_rows:
        price = next((row.get(key) for key in price_keys if row.get(key) not in (None, "")), None)
        quantity = next((row.get(key) for key in quantity_keys if row.get(key) not in (None, "")), None)
        try:
            price = float(price)
            quantity = int(float(quantity))
        except (TypeError, ValueError):
            continue
        if price <= 0 or quantity <= 0:
            continue
        weighted_value += price * quantity
        total_quantity += quantity
        if execution_time is None:
            execution_time = next(
                (str(row[key]) for key in (
                    "OrderGeneratedDateTime", "ExchangeTransactTime",
                    "LastUpdateDateTime", "ExecutionTime"
                ) if row.get(key)),
                None
            )

    if total_quantity:
        return weighted_value / total_quantity, execution_time
    return None, None


def _target_unique_id(trade_id, target_number):
    digest = hashlib.sha256(f"{trade_id}:TARGET:{target_number}".encode()).hexdigest()[:18]
    return "WT" + digest


def _place_target_order(trade, target_number, target_points):
    quantity = int(trade.get("original_quantity") or (int(trade["lot_size"]) * int(trade.get("lot_count") or 1)))
    target_price = round_to_tick(
        float(trade["average_entry_price"]) + float(target_points),
        float(trade["tick_size"]),
        "SELL"
    )
    unique = _target_unique_id(trade["trade_id"], target_number)

    # Persist target intent before contacting XTS.
    strategy_db.save_target_order(
        trade_id=trade["trade_id"],
        target_number=target_number,
        target_points=target_points,
        target_price=target_price,
        quantity=quantity,
        order_unique_identifier=unique,
        broker_status="SUBMITTING"
    )
    strategy_db.save_order(
        alert_id=trade["entry_alert_id"],
        leg=f"TARGET_{target_number}",
        side="SELL",
        instrument_id=trade["instrument_id"],
        exchange_segment=trade["exchange_segment"],
        quantity=quantity,
        limit_price=target_price,
        order_unique_identifier=unique,
        broker_status="SUBMITTING"
    )

    _audit(
        trade["entry_alert_id"],
        "TARGET_ORDER_SUBMISSION_PREPARED",
        target_number=target_number,
        target_points=target_points,
        target_price=target_price,
        quantity=quantity,
        order_unique_identifier=unique
    )
    ic_order(
        "target_submit",
        trade["entry_alert_id"],
        "target_number", target_number,
        "instrument_id", trade["instrument_id"],
        "quantity", quantity,
        "target_price", target_price,
        "unique_identifier", unique
    )
    try:
        response = _XTS.place_limit_order(
            exchange_segment=trade["exchange_segment"],
            instrument_id=trade["instrument_id"],
            product_type=trade["product_type"],
            side="SELL",
            quantity=quantity,
            limit_price=target_price,
            unique_identifier=unique
        )
    except Exception as exc:
        ic_error(
            "target_submission_exception",
            trade["entry_alert_id"],
            "target_number", target_number,
            "exception", type(exc).__name__
        )
        strategy_db.update_target_order(
            unique, broker_status="UNKNOWN",
            response_json=json.dumps({"exception": type(exc).__name__})
        )
        update_order(unique, broker_status="UNKNOWN")
        raise OrderUncertain(
            f"Target {target_number} submission outcome is unknown; broker reconciliation required."
        ) from exc

    order_id, status, filled = _extract_order_detail(response)
    ic_order(
        "target_response",
        trade["entry_alert_id"],
        "target_number", target_number,
        "broker_order_id", order_id,
        "status", status,
        "filled_quantity", filled,
        "target_price", target_price
    )
    average, execution_time = _extract_order_extras(response)[1:]
    strategy_db.update_target_order(
        unique,
        broker_order_id=order_id,
        broker_status=status,
        filled_quantity=filled,
        average_price=average,
        execution_time=execution_time,
        response_json=json.dumps(safe_response(response), default=str)
    )
    update_order(
        unique,
        broker_order_id=order_id,
        broker_status=status,
        filled_quantity=filled,
        average_price=average,
        execution_time=execution_time,
        response_json=json.dumps(safe_response(response), default=str)
    )

    if not order_id or (isinstance(response, dict) and response.get("type") == "error"):
        raise OrderUncertain(
            f"Target {target_number} has no confirmed broker order ID; reconciliation required."
        )
    if _normal_status(status) in {"rejected", "cancelled", "canceled", "expired"}:
        is_mock_entry = str(
            trade.get("entry_order_id") or ""
        ).startswith("MOCK-ENTRY-")

        _audit(
            trade["entry_alert_id"],
            "TARGET_ORDER_TERMINATED",
            target_number=target_number,
            broker_order_id=order_id,
            broker_status=status,
            filled_quantity=filled,
            target_price=target_price,
            is_mock_entry=is_mock_entry
        )

        # For a mock entry, a rejected target is a recorded broker outcome,
        # not a reason to stop submitting the remaining target orders.
        if is_mock_entry:
            return {
                "target_number": target_number,
                "target_price": target_price,
                "quantity": quantity,
                "order_id": order_id,
                "status": status
            }

        raise OrderUncertain(
            f"Target {target_number} was not accepted "
            f"(broker status={status}); reconciliation required."
        )

    _audit(
        trade["entry_alert_id"],
        "TARGET_ORDER_SUBMITTED",
        target_number=target_number,
        broker_order_id=order_id,
        broker_status=status,
        filled_quantity=filled,
        target_price=target_price,
        response=safe_response(response)
    )
    return {
        "target_number": target_number,
        "target_price": target_price,
        "quantity": quantity,
        "order_id": order_id,
        "status": status
    }


def _get_order_record_for_entry(alert_id):
    unique = "WA" + hashlib.sha256(f"{alert_id}:ENTRY".encode()).hexdigest()[:18]
    return strategy_db.get_order_by_unique_id(unique)


def _cancel_and_confirm_order(order_id, unique_id, alert_id, leg):
    """Cancel if still live, then require a confirmed terminal order-history state."""
    try:
        history = _XTS.order_history(order_id)
        _, status, filled = _extract_order_detail(history)
        ic_order(
            "cancel_reconciliation_started",
            alert_id,
            "leg", leg,
            "broker_order_id", order_id,
            "initial_status", status,
            "filled_quantity", filled
        )
    except Exception as exc:
        raise OrderUncertain(f"Cannot reconcile {leg} order {order_id} before cancellation.") from exc

    if not _is_terminal_status(status):
        try:
            cancel_response = _XTS.cancel_order(order_id, unique_id)
            _, cancel_status, cancel_filled = _extract_order_detail(cancel_response)

            ic_order(
                "cancel_request_sent",
                alert_id,
                "leg", leg,
                "broker_order_id", order_id,
                "cancel_status", cancel_status,
                "filled_quantity", cancel_filled
            )
            _audit(
                alert_id, "ORDER_CANCEL_REQUESTED", leg=leg,
                broker_order_id=order_id,
                response=safe_response(cancel_response)
            )
        except Exception as exc:
            _audit(alert_id, "ORDER_CANCEL_CALL_FAILED", leg=leg,
                   broker_order_id=order_id, error=str(exc))

        deadline = time.monotonic() + ORDER_WAIT_SECONDS
        while time.monotonic() < deadline:
            try:
                history = _XTS.order_history(order_id)
            except Exception as exc:
                ic_error(
                    "cancel_history_check_failed",
                    alert_id,
                    "leg", leg,
                    "broker_order_id", order_id,
                    "exception", type(exc).__name__
                )
                raise OrderUncertain(
                    f"Cannot confirm cancellation of {leg} order {order_id}."
                ) from exc
            _, status_now, filled_now = _extract_order_detail(history)
            if status_now != "UNKNOWN":
                status = status_now
            filled = max(filled, filled_now)
            if _is_terminal_status(status):
                break
            time.sleep(ORDER_POLL_SECONDS)

    if not _is_terminal_status(status):
        raise OrderUncertain(
            f"{leg} order {order_id} remains unconfirmed after cancellation request."
        )

    average, execution_time = _extract_order_extras(history)[1:]
    ic_order(
        "cancel_reconciliation_completed",
        alert_id,
        "leg", leg,
        "broker_order_id", order_id,
        "final_status", status,
        "filled_quantity", filled,
        "average_price", average
    )
    _audit(
        alert_id, "ORDER_CANCELLATION_RECONCILED", leg=leg,
        broker_order_id=order_id, final_status=status,
        filled_quantity=filled, average_price=average,
        execution_time=execution_time
    )
    return status, filled, average, execution_time


def _set_reconciliation_required(alert_id, message, trade_id=None):
    set_state(status="RECONCILIATION_REQUIRED", last_alert_id=alert_id)
    if trade_id:
        strategy_db.update_strategy_trade(trade_id, status="RECONCILIATION_REQUIRED")
    update_alert(alert_id, "RECONCILIATION_REQUIRED", message)
    ic_error("strategy reconciliation required", alert_id, message)


def _neutral_new_strategy(alert_id, reason):
    previous = get_state()
    set_state(
        state="NEUTRAL", symbol=None, option_type=None, expiry=None,
        strike=None, instrument_id=None, exchange_segment=None, tick_size=None,
        quantity=0, product_type=None, lot_size=None, average_entry_price=None,
        original_quantity=0, trading_date=None, status="READY",
        last_alert_id=alert_id
    )
    _audit(
        alert_id, "STATE_TRANSITION", previous_state=previous["state"],
        new_state="NEUTRAL", reason=reason,
        previous_quantity=previous.get("quantity")
    )
    ic_state(previous["state"], "-> NEUTRAL", alert_id, reason)


def _recover_failed_entry(alert_id, contract, requested_quantity, error):
    """Cancel/reconcile a non-full entry; flatten any actual partial fill."""
    record = _get_order_record_for_entry(alert_id)
    if not record:
        # Price checks or local validation can fail before an order is sent.
        return "NO_ORDER_SENT"

    order_id = record.get("broker_order_id")
    status = record.get("broker_status") or "UNKNOWN"
    filled = int(record.get("filled_quantity") or 0)
    unique = record["order_unique_identifier"]

    if not order_id:
        raise OrderUncertain(
            "Entry submission has no broker order ID; do not retry until broker order book is checked."
        ) from error

    status, filled, _, _ = _cancel_and_confirm_order(
        order_id, unique, alert_id, "ENTRY"
    )
    positions = _broker_net_quantity(contract, XTS_PRODUCT_TYPE)
    if positions is None or positions < 0:
        raise OrderUncertain(
            "Entry order is terminal, but broker net position could not be safely determined."
        ) from error

    if positions == 0:
        _neutral_new_strategy(alert_id, "Entry was not filled; broker confirms no open position")
        return "NO_POSITION"

    if positions != filled or positions > requested_quantity:
        raise OrderUncertain(
            f"Partial-entry reconciliation mismatch: order filled={filled}, broker net position={positions}."
        ) from error

    # Option B: flatten the actual partial fill before another entry is allowed.
    close_contract = {
        "instrument_id": contract["instrument_id"],
        "exchange_segment": contract["exchange_segment"],
        "tick_size": contract["tick_size"]
    }
    exit_result = _submit_and_wait(
        alert_id, "PARTIAL_ENTRY_ABORT_EXIT", "SELL", close_contract, positions
    )
    if int(exit_result["filled_quantity"]) != positions:
        raise OrderUncertain("Partial entry cleanup exit did not fill the full actual position.")
    after = _broker_net_quantity(contract, XTS_PRODUCT_TYPE)
    if after != 0:
        raise OrderUncertain(
            f"Partial entry cleanup order filled, but broker still reports net quantity {after}."
        )
    _neutral_new_strategy(alert_id, "Partial entry was flattened and broker confirms zero position")
    return "PARTIAL_POSITION_CLOSED"



def _handle_stop_hit(alert_id):
    trade = strategy_db.get_active_strategy_trade()
    ic_alert(
        "stop_hit_received",
        alert_id,
        "active_trade_found", bool(trade),
        "trade_id", trade.get("trade_id") if trade else None
    )

    if not trade:
        current = get_state()

        if current.get("status") != "READY" or current.get("state") != "NEUTRAL":
            set_state(
                status="RECONCILIATION_REQUIRED",
                last_alert_id=alert_id
            )
            update_alert(
                alert_id,
                "BLOCKED_RECONCILIATION",
                "Trading state is not neutral, but no active strategy trade is persisted"
            )
            _audit(
                alert_id,
                "STOP_HIT_BLOCKED",
                reason="Non-neutral trading state exists without a persisted active strategy trade",
                current_state=current.get("state"),
                current_status=current.get("status")
            )
            ic_error(
                "stop_hit_blocked_no_trade_record",
                alert_id,
                "current_state", current.get("state"),
                "current_status", current.get("status")
            )
            return {
                "status": "blocked",
                "message": "Trading state requires manual broker reconciliation; no active trade record is available for a safe automatic exit."
            }

        update_alert(
            alert_id,
            "IGNORED_NO_POSITION",
            "STOP_HIT received without an active strategy trade"
        )
        _audit(
            alert_id,
            "STOP_HIT_IGNORED",
            reason="No active strategy trade"
        )
        ic_alert(
            "stop_hit_ignored_no_position",
            alert_id
        )
        return {
            "status": "ignored",
            "message": "No active position to close."
        }

    if trade.get("stop_alert_id") and trade.get("status") in {
        "STOP_PROCESSING",
        "RECONCILIATION_REQUIRED"
    }:
        raise OrderUncertain(
            "A previous STOP_HIT is already in progress or needs reconciliation; "
            "do not submit another exit order."
        )

    strategy_db.update_strategy_trade(
        trade["trade_id"],
        status="STOP_PROCESSING",
        stop_alert_id=alert_id
    )

    _audit(
        alert_id,
        "STOP_HIT_RECEIVED",
        trade_id=trade["trade_id"],
        instrument_id=trade["instrument_id"],
        original_quantity=trade["original_quantity"]
    )

    # Reconcile and cancel all target orders concurrently.
    from concurrent.futures import ThreadPoolExecutor, as_completed

    targets = strategy_db.list_target_orders(trade["trade_id"])
    confirmed_target_fills = 0
    ic_order(
        "stop_hit_targets_identified",
        alert_id,
        "trade_id", trade["trade_id"],
        "target_count", len(targets)
    )
    # Validate all target orders before making broker requests.
    for target in targets:
        if not target.get("broker_order_id"):
            raise OrderUncertain(
                f"Target {target['target_number']} has no broker order ID; "
                "cannot safely calculate exit quantity."
            )

    results = []
    errors = []

    if targets:
        max_workers = min(len(targets), 5)

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            future_map = {
                executor.submit(
                    _cancel_and_confirm_order,
                    target["broker_order_id"],
                    target["order_unique_identifier"],
                    alert_id,
                    f"TARGET_{target['target_number']}"
                ): target
                for target in targets
            }

            for future in as_completed(future_map):
                target = future_map[future]

                try:
                    result = future.result()
                    results.append((target, result))
                    ic_order(
                        "stop_hit_target_cancel_confirmed",
                        alert_id,
                        "target_number", target["target_number"],
                        "broker_order_id", target["broker_order_id"],
                        "final_status", result[0],
                        "filled_quantity", result[1]
                    )
                except Exception as exc:
                    ic_error(
                        "stop_hit_target_cancel_failed",
                        alert_id,
                        "target_number", target["target_number"],
                        "broker_order_id", target["broker_order_id"],
                        "exception", type(exc).__name__
                    )
                    errors.append((target, exc))

    # Persist every successfully reconciled target.
    for target, result in results:
        status, filled, average, execution_time = result

        confirmed_filled = max(
            int(target.get("filled_quantity") or 0),
            int(filled)
        )

        confirmed_target_fills += confirmed_filled
        ic_execution(
            "stop_hit_target_fill_reconciled",
            alert_id,
            "target_number", target["target_number"],
            "confirmed_filled_quantity", confirmed_filled,
            "cumulative_target_fills", confirmed_target_fills
        )

        unique = target["order_unique_identifier"]

        strategy_db.update_target_order(
            unique,
            broker_status=status,
            filled_quantity=confirmed_filled,
            average_price=average,
            execution_time=execution_time
        )

        update_order(
            unique,
            broker_status=status,
            filled_quantity=confirmed_filled,
            average_price=average,
            execution_time=execution_time
        )

    # Block STOP_EXIT if any target could not be reconciled.
    if errors:
        ic_error(
            "stop_hit_target_reconciliation_failed",
            alert_id,
            "failed_target_count", len(errors),
            "failed_target_numbers",
            [target["target_number"] for target, exc in errors]
        )
        failed_targets = [
            f"TARGET_{target['target_number']}: {exc}"
            for target, exc in errors
        ]

        raise OrderUncertain(
            "Some target orders could not be reconciled: "
            + "; ".join(failed_targets)
        )

    # Every target must have a confirmed terminal broker status.
    for target in strategy_db.list_target_orders(trade["trade_id"]):
        if not _is_terminal_status(target.get("broker_status")):
            raise OrderUncertain(
                f"Target {target['target_number']} is not confirmed terminal. "
                "STOP_EXIT is blocked until target-order reconciliation completes."
            )

    # MOCK ENTRY: target orders are real, but entry position is simulated.
    if str(trade.get("entry_order_id") or "").startswith("MOCK-ENTRY-"):
        original_quantity = int(trade["original_quantity"])

        if confirmed_target_fills > original_quantity:
            raise OrderUncertain(
                "Target fills exceed the simulated entry quantity."
            )

        remaining = original_quantity - confirmed_target_fills

        strategy_db.update_strategy_trade(
            trade["trade_id"],
            remaining_quantity=0,
            status="CLOSED"
        )

        _audit(
            alert_id,
            "MOCK_POSITION_SQUARED_OFF_BY_STOP",
            trade_id=trade["trade_id"],
            original_quantity=original_quantity,
            target_fills=confirmed_target_fills,
            simulated_stop_exit_quantity=remaining
        )

        _neutral_new_strategy(
            alert_id,
            "STOP_HIT simulated square-off completed for mock entry"
        )

        update_alert(
            alert_id,
            "COMPLETED",
            f"STOP_HIT completed; simulated remaining quantity {remaining} squared off."
        )

        return {
            "status": "success",
            "action": "STOP_HIT",
            "simulated": True,
            "sold_quantity": remaining,
            "target_fills": confirmed_target_fills,
            "state": "NEUTRAL"
        }

    contract = {
        "instrument_id": trade["instrument_id"],
        "exchange_segment": trade["exchange_segment"],
        "tick_size": trade["tick_size"]
    }

    # Fetch broker position and exit quote concurrently.
    from concurrent.futures import ThreadPoolExecutor

    with ThreadPoolExecutor(max_workers=2) as executor:
        position_future = executor.submit(
            _broker_net_quantity,
            contract,
            trade["product_type"]
        )

        quote_future = executor.submit(
            _XTS.option_quote,
            contract["instrument_id"]
        )

        remaining = position_future.result()
        exit_quote = quote_future.result()

    ic_execution(
        "stop_hit_remaining_position",
        alert_id,
        "broker_remaining_quantity", remaining,
        "confirmed_target_fills", confirmed_target_fills,
        "original_quantity", trade["original_quantity"]
    )

    if remaining is None or remaining < 0:
        raise OrderUncertain(
            "Broker position response is missing or inconsistent after target cancellation."
        )

    expected_remaining = (
            int(trade["original_quantity"]) - confirmed_target_fills
    )

    if expected_remaining < 0 or remaining != expected_remaining:
        raise OrderUncertain(
            f"Target-fill reconciliation mismatch: "
            f"target fills={confirmed_target_fills}, "
            f"expected remaining={expected_remaining}, "
            f"broker net position={remaining}."
        )

    if remaining == 0:
        strategy_db.update_strategy_trade(
            trade["trade_id"],
            remaining_quantity=0,
            status="CLOSED"
        )

        _neutral_new_strategy(
            alert_id,
            "All target fills/previous executions closed the position"
        )

        update_alert(
            alert_id,
            "COMPLETED",
            "STOP_HIT reconciled; no remaining position to sell"
        )

        return {
            "status": "success",
            "action": "STOP_HIT",
            "sold_quantity": 0,
            "state": "NEUTRAL"
        }

    if remaining > int(trade["original_quantity"]):
        raise OrderUncertain(
            f"Broker net position {remaining} exceeds original trade quantity "
            f"{trade['original_quantity']}."
        )

    strategy_db.update_strategy_trade(
        trade["trade_id"],
        remaining_quantity=remaining
    )

    execution = _submit_and_wait(
        alert_id,
        "STOP_EXIT",
        "SELL",
        contract,
        remaining,
        quote=exit_quote
    )
    ic_execution(
        "stop_exit_execution_received",
        alert_id,
        "requested_quantity", remaining,
        "filled_quantity", execution["filled_quantity"],
        "average_price", execution.get("average_price"),
        "order_id", execution.get("order_id")
    )
    if int(execution["filled_quantity"]) != remaining:
        raise OrderUncertain(
            "STOP_HIT exit did not fill the complete broker-confirmed remaining quantity."
        )

    after = _broker_net_quantity(
        contract,
        trade["product_type"]
    )
    ic_execution(
        "stop_exit_final_position_check",
        alert_id,
        "remaining_broker_quantity", after,
        "flat_confirmed", after == 0
    )
    if after != 0:
        raise OrderUncertain(
            f"STOP_HIT sell order filled, but broker net position is {after}; "
            "manual reconciliation required."
        )

    strategy_db.update_strategy_trade(
        trade["trade_id"],
        remaining_quantity=0,
        status="CLOSED"
    )

    _neutral_new_strategy(
        alert_id,
        "STOP_HIT exit fully filled and broker confirms zero position"
    )

    update_alert(
        alert_id,
        "COMPLETED",
        "Remaining position exited and broker confirms flat"
    )
    ic_alert(
        "stop_hit_completed",
        alert_id,
        "trade_id", trade["trade_id"],
        "sold_quantity", remaining,
        "final_position", after,
        "state", "NEUTRAL"
    )
    return {
        "status": "success",
        "action": "STOP_HIT",
        "sold_quantity": remaining,
        "execution": execution,
        "state": "NEUTRAL"
    }



def process_alert(payload):
    """Process BUY, legacy SELL, or the separate STOP_HIT TradingView signal."""
    alert_id = str(payload["alert_id"]).strip()
    raw_signal = payload.get("signal")
    signal = str(raw_signal).strip().upper() if isinstance(raw_signal, str) else raw_signal
    option_type = str(payload.get("option_type") or "").strip().upper()

    with _PROCESS_LOCK:
        current = get_state()
        process_started = time.monotonic()
        _audit(
            alert_id, "ALERT_PROCESSING_STARTED", signal=signal,
            option_type=option_type or None, current_state=current["state"],
            current_status=current["status"]
        )

        # STOP_HIT is deliberately allowed through even if the strategy is in a
        # reconciliation state: it must still be able to cancel known targets.
        if signal == "STOP_HIT" or signal == 2:
            try:
                if signal == 2 and option_type:
                    trade = strategy_db.get_active_strategy_trade()
                    if trade and trade["option_type"] != option_type:
                        update_alert(alert_id, "IGNORED_TYPE_MISMATCH", "SELL option type does not match active trade")
                        return {"status": "ignored", "message": "SELL option type does not match active position."}
                result = _handle_stop_hit(alert_id)
                _audit_completion(alert_id, process_started, result.get("status"), action="STOP_HIT")
                return result
            except Exception as exc:
                trade = strategy_db.get_active_strategy_trade()
                _set_reconciliation_required(alert_id, str(exc), trade["trade_id"] if trade else None)
                _audit_completion(alert_id, process_started, "RECONCILIATION_REQUIRED", error=str(exc))
                raise

        try:
            signal = int(signal)
        except (TypeError, ValueError):
            update_alert(alert_id, "FAILED_VALIDATION", "Unsupported signal")
            return {"status": "error", "message": "Unsupported signal."}

        if signal != 1:
            update_alert(alert_id, "FAILED_VALIDATION", "Only BUY or STOP_HIT is supported by the new strategy")
            return {"status": "error", "message": "Only BUY (1) or STOP_HIT is supported."}
        if option_type not in ("CE", "PE"):
            update_alert(alert_id, "FAILED_VALIDATION", "option_type must be CE or PE")
            return {"status": "error", "message": "option_type must be CE or PE."}

        today = _trading_date()
        current = get_state()
        active_trade = strategy_db.get_active_strategy_trade()

        # A prior-day open trade must be reconciled before any new-day entry.
        if active_trade and active_trade["trading_date"] != today:
            # First make sure no DAY target order from the previous session can
            # remain live and later create an unintended short position.
            for old_target in strategy_db.list_target_orders(active_trade["trade_id"]):
                if not old_target.get("broker_order_id"):
                    _set_reconciliation_required(
                        alert_id,
                        "Previous trading day's target order has no broker ID; manual reconciliation is required.",
                        active_trade["trade_id"]
                    )
                    return {"status": "blocked", "message": "Previous target order requires reconciliation."}
                old_status, old_filled, old_average, old_execution_time = _cancel_and_confirm_order(
                    old_target["broker_order_id"],
                    old_target["order_unique_identifier"],
                    alert_id,
                    f"PREVIOUS_DAY_TARGET_{old_target['target_number']}"
                )
                strategy_db.update_target_order(
                    old_target["order_unique_identifier"],
                    broker_status=old_status, filled_quantity=old_filled,
                    average_price=old_average, execution_time=old_execution_time
                )
            old_contract = {
                "instrument_id": active_trade["instrument_id"],
                "exchange_segment": active_trade["exchange_segment"],
                "tick_size": active_trade["tick_size"]
            }
            old_qty = _broker_net_quantity(old_contract, active_trade["product_type"])
            if old_qty == 0:
                strategy_db.update_strategy_trade(
                    active_trade["trade_id"], remaining_quantity=0, status="CLOSED"
                )
                _neutral_new_strategy(alert_id, "Previous trading day's position is confirmed flat")
                current = get_state()
            else:
                _set_reconciliation_required(
                    alert_id,
                    "A previous trading day's position is still open or broker position is uncertain; STOP_HIT/reconciliation is required.",
                    active_trade["trade_id"]
                )
                return {"status": "blocked", "message": "Previous trading day's position must be reconciled first."}

        if current["status"] != "READY":
            update_alert(alert_id, "BLOCKED_RECONCILIATION", "Trading state requires broker reconciliation")
            return {"status": "blocked", "message": "Trading state requires broker reconciliation; no entry order sent."}

        if current["state"] != "NEUTRAL":
            update_alert(alert_id, "IGNORED_POSITION_OPEN", "An existing position is already active")
            return {"status": "ignored", "message": "An existing position is active; no second entry is allowed."}

        if strategy_db.daily_entry_used(today):
            update_alert(alert_id, "IGNORED_DAILY_LIMIT", "One successful entry has already been used today")
            _audit(alert_id, "DAILY_ENTRY_BLOCKED", trading_date=today)
            return {"status": "ignored", "message": "Today's one-entry limit has already been used."}

        if not strategy_db.reserve_daily_entry(today, alert_id):
            update_alert(alert_id, "BLOCKED_ENTRY_IN_PROGRESS", "Another entry attempt is already in progress today")
            return {"status": "blocked", "message": "An entry attempt is already in progress or awaiting reconciliation."}
        reservation_taken = True

        try:
            master = _get_master()

            future = find_nearest_nifty_future(master)

            future_quote = _XTS.quote(
                "NSEFO",
                future["instrument_id"]
            )

            futures_ltp = float(
                future_quote["Touchline"]["LastTradedPrice"]
            )

            if futures_ltp <= 0:
                raise RuntimeError(
                    f"Invalid NIFTY Futures LTP: {futures_ltp}"
                )

            atm_strike, target_strike = calculate_nifty_option_strike(
                futures_ltp,
                option_type
            )

            ic_ltp(
                "nifty_futures_received",
                alert_id,
                "futures_ltp", futures_ltp
            )

            ic_instrument(
                "nifty_futures_selected",
                alert_id,
                "expiry", future["expiry"],
                "instrument_id", future["instrument_id"],
                "display_name", future["display_name"],
                "futures_ltp", futures_ltp,
                "atm_strike", atm_strike,
                "target_strike", target_strike
            )

            contract = find_nifty_contract(
                master,
                target_strike,
                option_type
            )

            ic_instrument(
                "strategy_contract_selected",
                alert_id,
                "option_type", option_type,
                "expiry", contract["expiry"],
                "strike", contract["strike"],
                "instrument_id", contract["instrument_id"],
                "lot_size", contract["lot_size"]
            )
            lot_count = int(ENTRY_LOT_COUNT)
            quantity = int(contract["lot_size"]) * lot_count

            # Refuse to mix this automated strategy with a pre-existing manual position.
            before_qty = _broker_net_quantity(contract, XTS_PRODUCT_TYPE)
            if before_qty is None or before_qty != 0:
                raise OrderUncertain(
                    f"Selected contract has pre-existing or unverified broker net quantity ({before_qty}); entry blocked."
                )

            _audit(
                alert_id, "CONTRACT_SELECTED",
                futures_ltp=futures_ltp,
                atm_strike=atm_strike,
                option_type=option_type, expiry=contract["expiry"],
                strike=contract["strike"], instrument_id=contract["instrument_id"],
                lot_size=contract["lot_size"], lot_count=lot_count,
                quantity=quantity
            )

            try:
                execution = _submit_and_wait(
                    alert_id, "ENTRY", "BUY", contract, quantity
                )
            except Exception as entry_error:
                recovery = _recover_failed_entry(
                    alert_id, contract, quantity, entry_error
                )
                if recovery in {"NO_ORDER_SENT", "NO_POSITION", "PARTIAL_POSITION_CLOSED"}:
                    strategy_db.release_daily_entry_reservation(today, alert_id)
                    reservation_taken = False
                    update_alert(
                        alert_id, "ENTRY_ABORTED",
                        "Entry did not fill the configured quantity; any partial fill was flattened and broker confirmed flat."
                    )
                    return {
                        "status": "entry_aborted", "recovery": recovery,
                        "message": "Entry was not fully filled. Any partial position was closed; another attempt is allowed today."
                    }
                raise

            if int(execution["filled_quantity"]) != quantity:
                recovery = _recover_failed_entry(
                    alert_id, contract, quantity,
                    RuntimeError("Entry fill quantity differs from requested quantity")
                )
                if recovery in {"NO_POSITION", "PARTIAL_POSITION_CLOSED"}:
                    strategy_db.release_daily_entry_reservation(today, alert_id)
                    reservation_taken = False
                    update_alert(alert_id, "ENTRY_ABORTED", "Partial entry flattened; retry allowed")
                    return {"status": "entry_aborted", "recovery": recovery}
                raise OrderUncertain("Entry quantity mismatch requires reconciliation.")

            if execution.get("mock"):
                average_price = float(execution["average_price"])
                execution_time = execution.get("execution_time")
            else:
                average_price, execution_time = _average_price_from_broker(
                    execution["order_id"]
                )

                if average_price is None and execution.get("average_price") not in (None, ""):
                    try:
                        average_price = float(execution["average_price"])
                    except (TypeError, ValueError):
                        average_price = None

            if average_price is None or average_price <= 0:
                average_price = None
                try:
                    average_price = float(execution["average_price"])
                except (TypeError, ValueError):
                    average_price = None
            if average_price is None or average_price <= 0:
                # Position exists and daily permission is consumed even if the
                # broker's average fill price cannot yet be read.
                average_price = None

            trade_id = "TR" + hashlib.sha256(alert_id.encode()).hexdigest()[:20]
            new_state = "CALL_LONG" if option_type == "CE" else "PUT_LONG"

            # Persist the filled position, daily lock, and state in one SQLite
            # transaction BEFORE submitting any target order.
            persisted_status = "READY" if average_price is not None else "RECONCILIATION_REQUIRED"
            try:
                strategy_db.activate_strategy_trade(
                    trade={
                        "trade_id": trade_id, "trading_date": today,
                        "entry_alert_id": alert_id, "state": new_state,
                        "symbol": "NIFTY", "option_type": option_type,
                        "expiry": contract["expiry"], "strike": contract["strike"],
                        "instrument_id": contract["instrument_id"],
                        "exchange_segment": contract["exchange_segment"],
                        "tick_size": contract["tick_size"],
                        "lot_size": contract["lot_size"], "lot_count": lot_count,
                        "original_quantity": quantity, "remaining_quantity": quantity,
                        "average_entry_price": average_price,
                        "product_type": XTS_PRODUCT_TYPE,
                        "entry_order_id": execution["order_id"],
                        "status": "ENTRY_FILLED" if average_price is not None else "RECONCILIATION_REQUIRED"
                    },
                    state_values={
                        "state": new_state, "symbol": "NIFTY",
                        "option_type": option_type, "expiry": contract["expiry"],
                        "strike": contract["strike"], "tick_size": contract["tick_size"],
                        "instrument_id": contract["instrument_id"],
                        "exchange_segment": contract["exchange_segment"],
                        "quantity": quantity, "product_type": XTS_PRODUCT_TYPE,
                        "lot_size": contract["lot_size"],
                        "average_entry_price": average_price,
                        "original_quantity": quantity, "trading_date": today,
                        "status": persisted_status, "last_alert_id": alert_id
                    },
                    trading_date=today,
                    alert_id=alert_id
                )
                reservation_taken = False
            except Exception as persist_error:
                # Best-effort fail-closed marker. The broker has filled an entry,
                # so never treat a local persistence failure as an ordinary retry.
                try:
                    set_state(
                        state=new_state, symbol="NIFTY", option_type=option_type,
                        expiry=contract["expiry"], strike=contract["strike"],
                        tick_size=contract["tick_size"], instrument_id=contract["instrument_id"],
                        exchange_segment=contract["exchange_segment"], quantity=quantity,
                        product_type=XTS_PRODUCT_TYPE, lot_size=contract["lot_size"],
                        average_entry_price=average_price, original_quantity=quantity,
                        trading_date=today, status="RECONCILIATION_REQUIRED",
                        last_alert_id=alert_id
                    )
                    strategy_db.mark_daily_entry_used(today, alert_id)
                finally:
                    raise OrderUncertain(
                        "Entry filled at broker, but SQLite could not atomically persist the position and daily lock. Manual broker reconciliation is required."
                    ) from persist_error

            if average_price is None:
                _set_reconciliation_required(
                    alert_id,
                    "Entry is fully filled, but XTS did not provide a verifiable average fill price; targets were not submitted.",
                    trade_id
                )
                return {
                    "status": "reconciliation_required", "state": new_state,
                    "message": "Entry filled. Daily entry limit is consumed, but targets need average-price reconciliation."
                }

            trade = strategy_db.get_active_strategy_trade()
            placed_targets = []
            try:
                for number, points in enumerate(TARGET_POINTS, start=1):
                    placed_targets.append(
                        _place_target_order(trade, number, float(points))
                    )
            except Exception as target_error:
                _set_reconciliation_required(
                    alert_id,
                    f"Entry is open but target submission/reconciliation failed: {target_error}",
                    trade_id
                )
                raise

            strategy_db.update_strategy_trade(trade_id, status="ACTIVE")
            update_alert(alert_id, "COMPLETED", "Configured entry quantity filled; single target order submitted")
            _audit(
                alert_id, "STRATEGY_ENTRY_ACTIVE", trade_id=trade_id,
                average_entry_price=average_price, quantity=quantity,
                targets=placed_targets, daily_entry_used=True
            )
            _audit_completion(alert_id, process_started, "success", state=new_state)
            return {
                "status": "success", "action": "BUY", "state": new_state,
                "trade_id": trade_id, "contract": contract,
                "execution": execution, "average_entry_price": average_price,
                "targets": placed_targets, "daily_entry_used": True
            }

        except OrderUncertain as exc:
            _set_reconciliation_required(alert_id, str(exc))
            _audit_completion(alert_id, process_started, "RECONCILIATION_REQUIRED", error=str(exc))
            raise
        except Exception as exc:
            # Release only if no entry order intent reached SQLite. A persisted
            # order intent may have reached XTS and therefore needs reconciliation.
            if reservation_taken and _get_order_record_for_entry(alert_id) is None:
                strategy_db.release_daily_entry_reservation(today, alert_id)
                reservation_taken = False
            elif reservation_taken:
                _set_reconciliation_required(
                    alert_id,
                    "Entry order intent exists but the outcome was not safely resolved.",
                )
            if get_state()["status"] == "READY":
                update_alert(alert_id, "FAILED", str(exc))
            _audit_completion(alert_id, process_started, "failed", error=str(exc))
            raise



def startup_safety_check():
    """Recover verified mock trades; fail closed on uncertain broker orders."""
    state = get_state()
    trade = strategy_db.get_active_strategy_trade()

    if trade:
        targets = strategy_db.list_target_orders(trade["trade_id"])

        is_mock_entry = str(
            trade.get("entry_order_id") or ""
        ).startswith("MOCK-ENTRY-")

        terminal_unaccepted = {
            "rejected", "cancelled", "canceled", "expired"
        }

        targets_complete = (
            len(targets) == len(TARGET_POINTS)
            and all(
                target.get("broker_order_id")
                and _normal_status(target.get("broker_status"))
                    not in {"unknown", "submitting"}
                for target in targets
            )
        )

        # Recover a mock trade whose target orders are all known.
        # The monitor will continue checking their actual XTS histories.
        if (
            is_mock_entry
            and targets_complete
            and trade.get("status") in {
                "STOP_PROCESSING", "RECONCILIATION_REQUIRED"
            }
            and not trade.get("stop_alert_id")
        ):
            strategy_db.update_strategy_trade(
                trade["trade_id"],
                status="ACTIVE"
            )
            set_state(status="READY")

            _audit(
                trade["entry_alert_id"],
                "MOCK_TRADE_RECOVERED_AFTER_RESTART",
                trade_id=trade["trade_id"],
                target_count=len(targets),
                target_statuses=[
                    target.get("broker_status") for target in targets
                ]
            )

            return

        incomplete = (
            trade.get("status") in {
                "STOP_PROCESSING", "RECONCILIATION_REQUIRED"
            }
            or not targets_complete
            or any(
                not is_mock_entry
                and _normal_status(target.get("broker_status"))
                    in terminal_unaccepted
                for target in targets
            )
        )

        if incomplete and state.get("status") == "READY":
            set_state(status="RECONCILIATION_REQUIRED")
            strategy_db.update_strategy_trade(
                trade["trade_id"],
                status="RECONCILIATION_REQUIRED"
            )
            _audit(
                trade["entry_alert_id"],
                "STARTUP_RECONCILIATION_GUARD",
                reason="Incomplete target-order state detected after restart",
                trade_id=trade["trade_id"],
                target_count=len(targets)
            )

        return

    daily_control = strategy_db.get_daily_trade_control(_trading_date())

    if daily_control and daily_control.get("entry_in_progress") and not trade:
        pending_alert_id = daily_control.get("pending_alert_id")
        pending_order = (
            _get_order_record_for_entry(pending_alert_id)
            if pending_alert_id else None
        )

        if pending_order is None:
            strategy_db.release_daily_entry_reservation(
                _trading_date(), pending_alert_id
            )
            _audit(
                pending_alert_id,
                "STARTUP_ENTRY_RESERVATION_RELEASED",
                reason="No entry order intent exists; no broker order was submitted"
            )
        else:
            set_state(
                status="RECONCILIATION_REQUIRED",
                last_alert_id=pending_alert_id
            )
            _audit(
                pending_alert_id,
                "STARTUP_RECONCILIATION_GUARD",
                reason="A daily entry reservation has a persisted order intent and needs broker reconciliation"
            )
            return

    latest_entry = strategy_db.get_latest_entry_order()

    if latest_entry and not strategy_db.strategy_trade_exists_for_alert(
        latest_entry["alert_id"]
    ):
        status = _normal_status(latest_entry.get("broker_status"))
        filled = int(latest_entry.get("filled_quantity") or 0)

        if status in {"unknown", "submitting"} or filled > 0 or _is_filled_status(status):
            set_state(
                status="RECONCILIATION_REQUIRED",
                last_alert_id=latest_entry["alert_id"]
            )
            _audit(
                latest_entry["alert_id"],
                "STARTUP_RECONCILIATION_GUARD",
                reason="Entry order exists without a persisted strategy trade",
                broker_status=latest_entry.get("broker_status"),
                filled_quantity=filled
            )


_MONITOR_STARTED = False
_MONITOR_START_LOCK = threading.Lock()



def _monitor_active_trade_once():
    with _PROCESS_LOCK:
        trade = strategy_db.get_active_strategy_trade()
        if not trade or trade.get("status") in {
            "STOP_PROCESSING", "RECONCILIATION_REQUIRED"
        }:
            return

        is_mock_entry = str(
            trade.get("entry_order_id") or ""
        ).startswith("MOCK-ENTRY-")

        targets = strategy_db.list_target_orders(trade["trade_id"])
        if len(targets) != len(TARGET_POINTS):
            raise OrderUncertain(
                f"Active trade has {len(targets)} target orders; expected {len(TARGET_POINTS)} configured target order."
            )

        confirmed_target_fills = 0
        all_terminal = True

        for target in targets:
            order_id = target.get("broker_order_id")
            if not order_id:
                raise OrderUncertain(
                    f"Target {target['target_number']} has no broker order ID."
                )

            history = _XTS.order_history(order_id)
            _, status, filled = _extract_order_detail(history)

            if status == "UNKNOWN":
                raise OrderUncertain(
                    f"Target {target['target_number']} status is unknown."
                )

            confirmed_filled = max(
                int(target.get("filled_quantity") or 0),
                int(filled)
            )

            confirmed_target_fills += confirmed_filled

            average, execution_time = _extract_order_extras(history)[1:]

            strategy_db.update_target_order(
                target["order_unique_identifier"],
                broker_status=status,
                filled_quantity=confirmed_filled,
                average_price=average,
                execution_time=execution_time
            )

            update_order(
                target["order_unique_identifier"],
                broker_status=status,
                filled_quantity=confirmed_filled,
                average_price=average,
                execution_time=execution_time
            )

            if not _is_terminal_status(status):
                all_terminal = False

        original_quantity = int(trade["original_quantity"])

        if confirmed_target_fills > original_quantity:
            raise OrderUncertain(
                "Target fills exceed the simulated entry quantity."
            )

        expected_remaining = original_quantity - confirmed_target_fills

        # MOCK ENTRY: use the application's simulated position ledger.
        # Do not compare it with Aetram's actual net position.
        if is_mock_entry:
            strategy_db.update_strategy_trade(
                trade["trade_id"],
                remaining_quantity=expected_remaining
            )

            if expected_remaining == 0:
                # All simulated quantity has exited through target fills.
                # Cancel any remaining live target orders first.
                for target in targets:
                    if not _is_terminal_status(target.get("broker_status")):
                        status, filled, average, execution_time = (
                            _cancel_and_confirm_order(
                                target["broker_order_id"],
                                target["order_unique_identifier"],
                                trade["entry_alert_id"],
                                f"TARGET_{target['target_number']}"
                            )
                        )

                        strategy_db.update_target_order(
                            target["order_unique_identifier"],
                            broker_status=status,
                            filled_quantity=max(
                                int(target.get("filled_quantity") or 0),
                                int(filled)
                            ),
                            average_price=average,
                            execution_time=execution_time
                        )

                # Recalculate after cancellation reconciliation.
                refreshed_targets = strategy_db.list_target_orders(
                    trade["trade_id"]
                )
                total_fills = sum(
                    int(t.get("filled_quantity") or 0)
                    for t in refreshed_targets
                )

                if total_fills > original_quantity:
                    raise OrderUncertain(
                        "Reconciled target fills exceed simulated entry quantity."
                    )

                final_remaining = original_quantity - total_fills

                if final_remaining == 0:
                    strategy_db.update_strategy_trade(
                        trade["trade_id"],
                        remaining_quantity=0,
                        status="CLOSED"
                    )
                    _neutral_new_strategy(
                        trade["entry_alert_id"],
                        "Simulated position fully exited through target orders"
                    )
                    _audit(
                        trade["entry_alert_id"],
                        "MOCK_POSITION_CLOSED_BY_TARGETS",
                        trade_id=trade["trade_id"],
                        target_fills=total_fills
                    )

            # Rejected targets do not invalidate the simulated position.
            # Keep monitoring and wait for STOP_HIT if quantity remains.
            return

        # REAL ENTRY: retain actual broker-position reconciliation.
        contract = {
            "instrument_id": trade["instrument_id"],
            "exchange_segment": trade["exchange_segment"],
            "tick_size": trade["tick_size"]
        }

        net_quantity = _broker_net_quantity(
            contract, trade["product_type"]
        )

        if (
            net_quantity is None
            or net_quantity < 0
            or net_quantity > original_quantity
        ):
            raise OrderUncertain(
                "Broker net position is missing or inconsistent during target monitoring."
            )

        if net_quantity != expected_remaining:
            raise OrderUncertain(
                f"Target-monitor reconciliation mismatch: "
                f"target fills={confirmed_target_fills}, "
                f"expected remaining={expected_remaining}, "
                f"broker net position={net_quantity}."
            )

        strategy_db.update_strategy_trade(
            trade["trade_id"],
            remaining_quantity=net_quantity
        )

        if net_quantity == 0:
            for target in targets:
                if not _is_terminal_status(target.get("broker_status")):
                    _cancel_and_confirm_order(
                        target["broker_order_id"],
                        target["order_unique_identifier"],
                        trade["entry_alert_id"],
                        f"TARGET_{target['target_number']}"
                    )

            final_quantity = _broker_net_quantity(
                contract, trade["product_type"]
            )

            if final_quantity != 0:
                raise OrderUncertain(
                    f"Position changed during final reconciliation: {final_quantity}."
                )

            strategy_db.update_strategy_trade(
                trade["trade_id"],
                remaining_quantity=0,
                status="CLOSED"
            )
            _neutral_new_strategy(
                trade["entry_alert_id"],
                "All target exits completed; broker confirms zero net position"
            )
            return

        if all_terminal:
            raise OrderUncertain(
                f"All target orders are terminal while broker still reports "
                f"{net_quantity} open units; STOP_HIT/reconciliation required."
            )



def _target_monitor_loop():
    interval = max(5.0, float(ORDER_POLL_SECONDS))
    while True:
        time.sleep(interval)
        try:
            _monitor_active_trade_once()
        except Exception as exc:
            trade = strategy_db.get_active_strategy_trade()
            alert_id = trade["entry_alert_id"] if trade else None
            _set_reconciliation_required(
                alert_id, f"Target monitor could not safely reconcile broker state: {exc}",
                trade["trade_id"] if trade else None
            )
            logger.exception("Target monitor reconciliation failure")


def start_target_monitor():
    """Start one background reconciler for broker-side target fills."""
    global _MONITOR_STARTED
    with _MONITOR_START_LOCK:
        if _MONITOR_STARTED:
            return
        worker = threading.Thread(
            target=_target_monitor_loop,
            name="xts-target-monitor",
            daemon=True
        )
        worker.start()
        _MONITOR_STARTED = True
