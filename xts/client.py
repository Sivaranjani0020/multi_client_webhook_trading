"""client.py"""

import json
from threading import RLock
from urllib.parse import quote

from config import (
    XTS_INTERACTIVE_API_KEY,
    XTS_INTERACTIVE_API_SECRET,
    XTS_MARKET_API_KEY,
    XTS_MARKET_API_SECRET,
    XTS_SOURCE,
    XTS_ROOT,
    XTS_TIMEOUT_SECONDS,
    XTS_CLIENT_ID,
    NIFTY_INDEX_TOKEN,
    XTS_PROXY_HOST,
    XTS_PROXY_PORT,
    XTS_PROXY_USERNAME,
    XTS_PROXY_PASSWORD,
)

from xts.Connect import XTSConnect
from logger_config import get_logger
from ic_logger import ic_login, ic_error, ic_ltp


logger = get_logger(__name__)


class XTSService:

    def __init__(self):
        self.interactive = None
        self.market = None

        self.index_token = (
            int(NIFTY_INDEX_TOKEN)
            if NIFTY_INDEX_TOKEN
            else None
        )

        self._login_lock = RLock()

    # --------------------------------------------------
    # XTS LOGIN
    # --------------------------------------------------

    def login_with_status(self, force=False):
        """
        Attempts Interactive and Market Data login separately.

        Returns individual login statuses and safe messages.

        force=True:
            Attempts a fresh login even if sessions already exist.

        API secrets and session tokens are never returned.
        """

        with self._login_lock:

            # Reuse existing sessions unless a fresh login is requested.
            if (
                not force
                and self.interactive is not None
                and self.market is not None
            ):
                return {
                    "market_status": "SUCCESS",
                    "interactive_status": "SUCCESS",
                    "overall_status": "SUCCESS",
                    "market_message": "Already logged in",
                    "interactive_message": "Already logged in"
                }

            # Clear previous references before a fresh attempt.
            self.interactive = None
            self.market = None

            market_status = "FAILED"
            interactive_status = "FAILED"

            market_message = None
            interactive_message = None

            logger.info(
                "Starting XTS Interactive and Market login"
            )

            ic_login("login started")

            # Validate proxy configuration.
            proxy_values = [
                XTS_PROXY_HOST,
                XTS_PROXY_PORT,
                XTS_PROXY_USERNAME,
                XTS_PROXY_PASSWORD
            ]

            if not all(proxy_values):

                message = (
                    "Static IP proxy configuration "
                    "is incomplete in .env"
                )

                market_message = message
                interactive_message = message

                logger.error(message)
                ic_error("XTS login failed", message)

                return self._login_result(
                    market_status,
                    interactive_status,
                    market_message,
                    interactive_message
                )

            # Validate API credentials.
            required = [
                XTS_INTERACTIVE_API_KEY,
                XTS_INTERACTIVE_API_SECRET,
                XTS_MARKET_API_KEY,
                XTS_MARKET_API_SECRET
            ]

            if not all(required):

                message = (
                    "XTS API credentials are missing from .env"
                )

                market_message = message
                interactive_message = message

                logger.error(message)
                ic_error("XTS login failed", message)

                return self._login_result(
                    market_status,
                    interactive_status,
                    market_message,
                    interactive_message
                )

            # Build proxy configuration.
            proxy_url = (
                f"http://{quote(XTS_PROXY_USERNAME, safe='')}:"
                f"{quote(XTS_PROXY_PASSWORD, safe='')}@"
                f"{XTS_PROXY_HOST}:{XTS_PROXY_PORT}"
            )

            proxies = {
                "http": proxy_url,
                "https": proxy_url
            }

            # ------------------------------------------
            # 1. INTERACTIVE API LOGIN
            # ------------------------------------------

            try:

                interactive = XTSConnect(
                    XTS_INTERACTIVE_API_KEY,
                    XTS_INTERACTIVE_API_SECRET,
                    XTS_SOURCE,
                    root=XTS_ROOT,
                    proxies=proxies,
                    timeout=XTS_TIMEOUT_SECONDS
                )

                iresp = interactive.interactive_login()
                logger.info(
                    "Interactive login response received | type=%s",
                    iresp.get("type") if isinstance(iresp, dict) else type(iresp).__name__
                )

                if (
                    isinstance(iresp, dict)
                    and iresp.get("type") == "success"
                ):

                    self.interactive = interactive

                    interactive_status = "SUCCESS"
                    interactive_message = (
                        "Interactive login successful"
                    )

                    logger.info(
                        "XTS Interactive login successful | "
                        "Investor client: %s",
                        bool(interactive.isInvestorClient)
                    )

                    ic_login(
                        "interactive login successful",
                        "investor_client",
                        bool(interactive.isInvestorClient)
                    )

                else:

                    interactive_message = (
                        self._response_message(iresp)
                    )

                    logger.error(
                        "XTS Interactive login failed | %s",
                        interactive_message
                    )

                    ic_error(
                        "interactive login failed",
                        interactive_message
                    )

            except Exception as exc:

                interactive_message = (
                    f"Interactive login request failed "
                    f"({type(exc).__name__})"
                )

                logger.exception(
                    "XTS Interactive login failed"
                )

                ic_error(
                    "interactive login failed",
                    interactive_message
                )

            # ------------------------------------------
            # 2. MARKET DATA API LOGIN
            # ------------------------------------------

            try:

                market = XTSConnect(
                    XTS_MARKET_API_KEY,
                    XTS_MARKET_API_SECRET,
                    XTS_SOURCE,
                    root=XTS_ROOT,
                    proxies=proxies,
                    timeout=XTS_TIMEOUT_SECONDS
                )

                mresp = market.marketdata_login()

                if (
                    isinstance(mresp, dict)
                    and mresp.get("type") == "success"
                ):

                    self.market = market

                    market_status = "SUCCESS"
                    market_message = (
                        "Market Data login successful"
                    )

                    logger.info(
                        "XTS Market Data login successful"
                    )

                    ic_login(
                        "market login successful"
                    )

                else:

                    market_message = (
                        self._response_message(mresp)
                    )

                    logger.error(
                        "XTS Market Data login failed | %s",
                        market_message
                    )

                    ic_error(
                        "market login failed",
                        market_message
                    )

            except Exception as exc:

                market_message = (
                    f"Market Data login request failed "
                    f"({type(exc).__name__})"
                )

                logger.exception(
                    "XTS Market Data login failed"
                )

                ic_error(
                    "market login failed",
                    market_message
                )

            # ------------------------------------------
            # FINAL LOGIN RESULT
            # ------------------------------------------

            result = self._login_result(
                market_status,
                interactive_status,
                market_message,
                interactive_message
            )

            if result["overall_status"] == "SUCCESS":

                logger.info(
                    "Both XTS sessions are ready"
                )

                ic_login(
                    "both sessions ready",
                    "investor_client",
                    bool(self.interactive.isInvestorClient)
                )

            else:

                logger.warning(
                    "XTS login incomplete | Market=%s | Interactive=%s",
                    market_status,
                    interactive_status
                )

            return result

    @staticmethod
    def _login_result(
        market_status,
        interactive_status,
        market_message,
        interactive_message
    ):

        overall_status = (
            "SUCCESS"
            if (
                market_status == "SUCCESS"
                and interactive_status == "SUCCESS"
            )
            else "FAILED"
        )

        return {
            "market_status": market_status,
            "interactive_status": interactive_status,
            "overall_status": overall_status,
            "market_message": market_message,
            "interactive_message": interactive_message
        }

    @staticmethod
    def _response_message(response):

        if isinstance(response, dict):

            description = response.get("description")

            if description:
                return str(safe_response({
                    "description": description
                })["description"])

            return "XTS returned an unsuccessful login response"

        return "XTS returned an invalid login response"

    def login(self):
        """
        Existing trading-code login method.

        Keeps the previous behaviour:
        - Returns when both sessions are already available.
        - Raises an exception if either login fails.
        """

        result = self.login_with_status()

        if result["overall_status"] != "SUCCESS":

            raise RuntimeError(
                "XTS login failed | "
                f"Market: {result['market_message']} | "
                f"Interactive: {result['interactive_message']}"
            )

    # --------------------------------------------------
    # INDEX TOKEN
    # --------------------------------------------------

    def _find_index_token(self):

        if self.index_token:
            return self.index_token

        response = self.market.get_index_list(
            self.market.EXCHANGE_NSECM
        )

        if (
            not isinstance(response, dict)
            or response.get("type") != "success"
        ):
            raise RuntimeError(
                f"Unable to fetch NSE index list: "
                f"{safe_response(response)}"
            )

        result = response.get("result")

        if isinstance(result, str):

            try:
                result = json.loads(result)

            except json.JSONDecodeError:
                pass

        matches = []

        def walk(obj):

            if isinstance(obj, dict):

                name = " ".join(
                    str(obj.get(k, ""))
                    for k in (
                        "indexName",
                        "name",
                        "Name",
                        "index",
                        "IndexName",
                        "description"
                    )
                ).upper()

                token = next(
                    (
                        obj.get(k)
                        for k in (
                            "exchangeInstrumentID",
                            "ExchangeInstrumentID",
                            "exchangeInstrumentId",
                            "instrumentID",
                            "token",
                            "Token"
                        )
                        if obj.get(k) not in (None, "")
                    ),
                    None
                )

                norm = " ".join(
                    name.replace("_", " ")
                    .replace("-", " ")
                    .split()
                )

                if token is not None and (
                    norm == "NIFTY 50"
                    or norm == "NIFTY50"
                    or norm == "NIFTY"
                ):
                    matches.append(int(token))

                for value in obj.values():
                    walk(value)

            elif isinstance(obj, (list, tuple)):

                for value in obj:
                    walk(value)

        walk(result)

        if not matches:

            raise RuntimeError(
                "Could not identify NIFTY 50 index token "
                "from XTS get_index_list. Set "
                "NIFTY_INDEX_TOKEN in .env using the exact "
                "token returned by XTS."
            )

        self.index_token = matches[0]

        logger.info(
            "Resolved NIFTY 50 index token: %s",
            self.index_token
        )

        return self.index_token

    # --------------------------------------------------
    # QUOTE METHODS
    # --------------------------------------------------

    @staticmethod
    def _quote_object(response):

        if (
            not isinstance(response, dict)
            or response.get("type") != "success"
        ):
            raise RuntimeError(
                f"XTS quote request failed: "
                f"{safe_response(response)}"
            )

        items = (
            response.get("result") or {}
        ).get("listQuotes") or []

        if not items:
            raise RuntimeError(
                "XTS returned an empty quote list"
            )

        quote = items[0]

        if isinstance(quote, str):
            quote = json.loads(quote)

        if (
            isinstance(quote, dict)
            and isinstance(quote.get("Touchline"), dict)
        ):
            return quote

        return quote

    def quote(self, exchange_segment, instrument_id):

        segment_id = (
            1
            if str(exchange_segment).upper()
            in ("NSECM", "1")
            else 2
        )

        response = self.market.get_quote(
            Instruments=[
                {
                    "exchangeSegment": segment_id,
                    "exchangeInstrumentID": int(instrument_id)
                }
            ],
            xtsMessageCode=1502,
            publishFormat="JSON"
        )

        return self._quote_object(response)

    # --------------------------------------------------
    # NIFTY SPOT LTP
    # --------------------------------------------------

    def nifty_spot_ltp(self):

        from datetime import datetime
        from zoneinfo import ZoneInfo

        self.login()

        retrieval_time = datetime.now(
            ZoneInfo("Asia/Kolkata")
        ).isoformat(timespec="milliseconds")

        token = self._find_index_token()
        exchange_segment = 1

        logger.info(
            "Fetching NIFTY spot quote | "
            "segment=%s | token=%s | time=%s",
            exchange_segment,
            token,
            retrieval_time
        )

        try:

            quote = self.quote("NSECM", token)

            touchline = quote.get("Touchline") or {}

            ltp = (
                touchline.get("LastTradedPrice")
                or quote.get("LastTradedPrice")
            )

            if ltp is None or float(ltp) <= 0:

                raise RuntimeError(
                    f"NIFTY index quote has no valid LTP: {quote}"
                )

            value = float(ltp)

            exchange_timestamp = (
                touchline.get("LastUpdateTime")
                or quote.get("LastUpdateTime")
                or touchline.get("LastTradedTime")
                or quote.get("LastTradedTime")
            )

            logger.info(
                "NIFTY quote received | LTP=%.2f | "
                "token=%s | segment=%s | "
                "exchange_timestamp=%s | retrieved_at=%s",
                value,
                token,
                exchange_segment,
                exchange_timestamp,
                retrieval_time
            )

            ic_ltp(
                "NIFTY spot",
                value,
                "token",
                token,
                "segment",
                exchange_segment,
                "exchange_timestamp",
                exchange_timestamp,
                "retrieved_at",
                retrieval_time
            )

            return value

        except Exception as exc:

            logger.exception(
                "NIFTY spot quote failed | "
                "token=%s | segment=%s",
                token,
                exchange_segment
            )

            ic_error(
                "NIFTY quote failed",
                "token",
                token,
                "segment",
                exchange_segment,
                "error",
                str(exc)
            )

            raise

    # --------------------------------------------------
    # OPTION QUOTE
    # --------------------------------------------------

    def option_quote(self, instrument_id):

        self.login()

        quote = self.quote("NSEFO", instrument_id)

        touch = quote.get("Touchline") or {}

        ltp = (
            touch.get("LastTradedPrice")
            or quote.get("LastTradedPrice")
        )

        if ltp is None:

            raise RuntimeError(
                "Option quote does not contain LastTradedPrice"
            )

        ltp = float(ltp)

        bid = first_price(
            touch,
            ("BestBidPrice", "BestBid", "BidPrice")
        )

        ask = first_price(
            touch,
            ("BestAskPrice", "BestAsk", "AskPrice")
        )

        depth = (
            quote.get("MarketDepth")
            or quote.get("marketDepth")
            or {}
        )

        if bid is None:

            bid = depth_price(
                depth,
                ("BidInfo", "bidInfo", "Bids", "bids")
            )

        if ask is None:

            ask = depth_price(
                depth,
                ("AskInfo", "askInfo", "Asks", "asks")
            )

        return {
            "ltp": ltp,
            "best_bid": bid,
            "best_ask": ask,
            "raw": quote
        }

    # --------------------------------------------------
    # ORDER METHODS
    # --------------------------------------------------

    def order_history(self, app_order_id):

        self.login()

        return self.interactive.get_order_history(
            app_order_id,
            clientID=XTS_CLIENT_ID or None
        )

    def net_positions(self):

        self.login()

        return self.interactive.get_position_netwise(
            clientID=XTS_CLIENT_ID or None
        )

    def place_limit_order(
        self, exchange_segment, instrument_id, product_type, side,
        quantity, limit_price, unique_identifier
    ):
        """Submit one regular DAY LIMIT order through XTS Interactive."""

        self.login()
        payload = {
            "exchangeSegment": exchange_segment,
            "exchangeInstrumentID": int(instrument_id),
            "productType": product_type,
            "orderType": "LIMIT",
            "orderSide": side,
            "timeInForce": "DAY",
            "disclosedQuantity": 0,
            "orderQuantity": int(quantity),
            "limitPrice": float(limit_price),
            "stopPrice": 0,
            "orderUniqueIdentifier": unique_identifier,
            "apiOrderSource": "WEBAPI",
            "clientID": XTS_CLIENT_ID or None
        }


        return self.interactive.place_order(**payload)

    def cancel_order(self, app_order_id, order_unique_identifier):
        """Cancel one open regular order using its XTS order ID and unique ID."""
        self.login()
        return self.interactive.cancel_order(
            appOrderID=app_order_id,
            orderUniqueIdentifier=order_unique_identifier,
            clientID=XTS_CLIENT_ID or None
        )

    def trade_book(self):
        """Return today's broker trade book for fill-price reconciliation."""
        self.login()
        return self.interactive.get_trade(
            clientID=XTS_CLIENT_ID or None
        )


# --------------------------------------------------
# PRICE HELPERS
# --------------------------------------------------

def first_price(obj, keys):

    for key in keys:

        value = (
            obj.get(key)
            if isinstance(obj, dict)
            else None
        )

        if isinstance(value, dict):

            value = (
                value.get("Price")
                or value.get("price")
            )

        try:

            if (
                value not in (None, "", 0, "0")
                and float(value) > 0
            ):
                return float(value)

        except (TypeError, ValueError):
            pass

    return None


def depth_price(depth, keys):

    if not isinstance(depth, dict):
        return None

    for key in keys:

        entries = depth.get(key)

        if isinstance(entries, list) and entries:

            entry = entries[0]

            if isinstance(entry, dict):

                return first_price(
                    entry,
                    ("Price", "price", "BestPrice")
                )

    return None


# --------------------------------------------------
# SAFE RESPONSE
# --------------------------------------------------

def safe_response(response):

    if not isinstance(response, dict):
        return str(type(response).__name__)

    # Never expose token, secret, password or key fields.

    def clean(obj):

        if isinstance(obj, dict):

            return {
                k: (
                    "[REDACTED]"
                    if any(
                        s in k.lower()
                        for s in (
                            "token",
                            "secret",
                            "password",
                            "key"
                        )
                    )
                    else clean(v)
                )
                for k, v in obj.items()
            }

        if isinstance(obj, list):

            return [
                clean(x)
                for x in obj[:5]
            ]

        return obj

    return clean(response)
