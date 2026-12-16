"""This file finds the correct NIFTY option contract."""
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
import pandas as pd
from config import BASE_DIR, MASTER_DATA_DIR, SYMBOL, TIMEZONE,TEST_STRIKE_OFFSET_ENABLED,TEST_STRIKE_OFFSET_POINTS
from logger_config import get_logger
from ic_logger import ic_instrument

logger = get_logger(__name__)


def _now_ist():
    """Use the configured trading timezone, including on UTC-based AWS hosts."""
    return datetime.now(ZoneInfo(TIMEZONE))


DATA_DIR = MASTER_DATA_DIR
MASTER_FILE = DATA_DIR / "master_data.csv"
MASTER_DATE_FILE = DATA_DIR / "master_date.txt"

ALL_COLUMNS = ["ExchangeSegment","Token","LotSize","Symbol","DisplayName","InstrumentType","Series","ISIN","LastTradedPrice","Change","OpenInterest","TickSize","Multiplier","Decimals","UniqueId","Underlying","Expiry","Strike","OptionType","Description","Active","Tradable","SymbolName"]
NSECM_COLUMNS = [c for c in ALL_COLUMNS if c != "OptionType"]

def download_master(market_xt):
    logger.info("Downloading fresh XTS instrument master")
    response = market_xt.get_master(exchangeSegmentList=[market_xt.EXCHANGE_NSECM, market_xt.EXCHANGE_NSEFO])
    if not isinstance(response, dict) or response.get("type") != "success" or not response.get("result"):
        raise RuntimeError(f"XTS instrument master download failed: {response}")
    cm_rows, fo_rows = [], []
    for line in response["result"].strip().splitlines():
        fields = line.split("|")
        if fields[0] == market_xt.EXCHANGE_NSECM and len(fields) == len(NSECM_COLUMNS):
            cm_rows.append(fields)
        elif fields[0] == market_xt.EXCHANGE_NSEFO:
            if len(fields) == len(ALL_COLUMNS):
                fo_rows.append(fields)

            elif len(fields) == len(ALL_COLUMNS) - 2:
                fields = fields[:17] + [None, None] + fields[17:]
                fo_rows.append(fields)
    cm = pd.DataFrame(cm_rows, columns=NSECM_COLUMNS)
    cm["OptionType"] = None
    fo = pd.DataFrame(fo_rows, columns=ALL_COLUMNS)
    if cm.empty and fo.empty:
        raise RuntimeError("XTS returned no valid NSECM/NSEFO master rows")
    df = pd.concat([cm[ALL_COLUMNS], fo[ALL_COLUMNS]], ignore_index=True)
    for col in ("Token","LotSize","Multiplier","TickSize","Strike","OptionType"):
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df["Expiry"] = pd.to_datetime(df["Expiry"], errors="coerce")
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    temp = MASTER_FILE.with_suffix(".tmp")
    df.to_csv(temp, index=False)
    temp.replace(MASTER_FILE)
    MASTER_DATE_FILE.write_text(_now_ist().date().isoformat(), encoding="utf-8")
    logger.info("Instrument master ready: %s rows", len(df))
    ic_instrument("master refreshed", len(df))
    return df

def load_master(market_xt, force=False):
    today = _now_ist().date().isoformat()
    if force or not MASTER_FILE.exists() or not MASTER_DATE_FILE.exists() or MASTER_DATE_FILE.read_text().strip() != today:
        return download_master(market_xt)
    df = pd.read_csv(MASTER_FILE, low_memory=False)
    df["Expiry"] = pd.to_datetime(df["Expiry"], errors="coerce")
    for col in ("Token","LotSize","Multiplier","TickSize","Strike","OptionType"):
        df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


def find_nearest_nifty_future(master):
    today = pd.Timestamp(_now_ist().date())

    df = master[
        (master["ExchangeSegment"].astype(str).str.upper().isin(["NSEFO", "2"])) &
        (master["Symbol"].astype(str).str.upper() == SYMBOL) &
        (master["InstrumentType"].astype(str).str.upper() == "FUTIDX")
    ].copy()

    df = df[
        df["Expiry"].notna() &
        (df["Expiry"] >= today) &
        (df["Token"].notna())
    ]

    # Exclude calendar spreads; select normal NIFTY futures contracts.
    # Exclude calendar spreads using their description.
    df = df[
        ~df["Description"].astype(str).str.upper().str.contains(
            r"\bSPD\b",
            na=False
        )
    ]


    if df.empty:
        raise RuntimeError("No unexpired NIFTY Futures contracts found in master")

    expiry = df["Expiry"].min()
    nearest = df[df["Expiry"] == expiry]

    row = nearest.iloc[0]

    return {
        "expiry": expiry.strftime("%Y-%m-%d %H:%M:%S"),
        "instrument_id": int(row["Token"]),
        "display_name": str(row["DisplayName"]),
    }


def calculate_nifty_option_strike(futures_ltp, option_type):
    if option_type not in ("CE", "PE"):
        raise ValueError(f"Invalid option type: {option_type}")

    price = float(futures_ltp)

    if price <= 0:
        raise ValueError(f"Invalid NIFTY Futures LTP: {price}")

    atm_strike = int((price + 25) // 50) * 50

    if option_type == "CE":
        return atm_strike, atm_strike - 100

    return atm_strike, atm_strike + 100


def find_nifty_contract(master, target_strike, option_type):
    if option_type not in ("CE", "PE"):
        raise ValueError(f"Invalid option type: {option_type}")

    option_code = 3 if option_type == "CE" else 4

    df = master[
        (master["ExchangeSegment"].astype(str).str.upper().isin(["NSEFO", "2"])) &
        (master["Symbol"].astype(str).str.upper() == SYMBOL) &
        (master["OptionType"] == option_code)
    ].copy()

    now = pd.Timestamp(_now_ist().replace(tzinfo=None))

    df = df[
        df["Expiry"].notna() &
        (df["Expiry"] >= now)
    ]

    if df.empty:
        raise RuntimeError(
            f"No future NIFTY {option_type} contracts found in today's master"
        )

    expiry = df["Expiry"].min()
    exp_df = df[df["Expiry"] == expiry].copy()

    strike = float(target_strike)

    matching = exp_df[
        (exp_df["Strike"].astype(float) - strike).abs() < 0.000001
    ]

    if matching.empty:
        raise RuntimeError(
            f"Required {option_type} strike {strike} "
            f"not found for expiry {expiry}. No alternative strike selected."
        )

    row = matching.iloc[0]

    contract = {
        "symbol": SYMBOL,
        "expiry": expiry.strftime("%Y-%m-%d %H:%M:%S"),
        "strike": strike,
        "option_type": option_type,
        "instrument_id": int(row["Token"]),
        "exchange_segment": "NSEFO",
        "lot_size": int(row["Multiplier"]),
        "tick_size": float(row["TickSize"]),
        "display_name": str(row["DisplayName"]),
    }

    if contract["lot_size"] <= 0 or contract["tick_size"] <= 0:
        raise RuntimeError("Invalid lot size/tick size in instrument master")

    logger.info("Selected NIFTY contract: %s", contract)
    ic_instrument("contract selected", contract)

    return contract