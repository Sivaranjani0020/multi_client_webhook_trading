"""config.py"""
"""Environment-backed configuration for the isolated per-client execution worker."""
import os
from pathlib import Path
from dotenv import load_dotenv
BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / '.env')

def env_bool(name, default=False):
    v=os.getenv(name)
    return default if v is None else v.strip().lower() in {'1','true','yes','on'}
def env_int(name, default):
    try: return int(os.getenv(name, str(default)))
    except (TypeError, ValueError): return default
def env_float(name, default):
    try: return float(os.getenv(name, str(default)))
    except (TypeError, ValueError): return default
HOST=os.getenv('HOST','127.0.0.1')
PORT=env_int('PORT',8101)
TIMEZONE=os.getenv('TIMEZONE','Asia/Kolkata')
DATABASE_PATH=Path(os.getenv('DATABASE_PATH',str(BASE_DIR/'data'/'worker.db')))
if not DATABASE_PATH.is_absolute(): DATABASE_PATH=BASE_DIR/DATABASE_PATH
LOG_DIR=Path(os.getenv('LOG_DIR',str(BASE_DIR/'logs')))
if not LOG_DIR.is_absolute(): LOG_DIR=BASE_DIR/LOG_DIR
WEBHOOK_SECRET=os.getenv('WEBHOOK_SECRET','')
LIVE_TRADING_ENABLED=env_bool('LIVE_TRADING_ENABLED',False)
MOCK_REJECTED_ENTRY_AS_FILLED=env_bool('MOCK_REJECTED_ENTRY_AS_FILLED',False)
MOCK_ENTRY_FILL_PRICE=env_float('MOCK_ENTRY_FILL_PRICE',200.0)
SYMBOL='NIFTY'
ENTRY_LOT_COUNT=max(1,env_int('CLIENT_QUANTITY_LOTS',1))
TARGET_POINTS=(env_float('CLIENT_TARGET_POINTS',30.0),)
LOT_COUNT=ENTRY_LOT_COUNT
MAX_LOTS=ENTRY_LOT_COUNT
ORDER_POLL_SECONDS=env_float('ORDER_POLL_SECONDS',1.0)
ORDER_WAIT_SECONDS=env_int('ORDER_WAIT_SECONDS',3600)
MARKETABLE_LIMIT_BUFFER=env_float('MARKETABLE_LIMIT_BUFFER',0.50)
NIFTY_INDEX_TOKEN=os.getenv('NIFTY_INDEX_TOKEN','').strip()
XTS_ROOT=os.getenv('XTS_ROOT','https://secure.aetramtrades.in')
XTS_SOURCE=os.getenv('XTS_SOURCE','WEBAPI')
XTS_INTERACTIVE_API_KEY=os.getenv('XTS_INTERACTIVE_API_KEY','')
XTS_INTERACTIVE_API_SECRET=os.getenv('XTS_INTERACTIVE_API_SECRET','')
XTS_MARKET_API_KEY=os.getenv('XTS_MARKET_API_KEY','')
XTS_MARKET_API_SECRET=os.getenv('XTS_MARKET_API_SECRET','')
XTS_CLIENT_ID=os.getenv('XTS_CLIENT_ID','')
XTS_PROXY_HOST=os.getenv('XTS_PROXY_HOST','').strip()
XTS_PROXY_PORT=os.getenv('XTS_PROXY_PORT','443').strip()
XTS_PROXY_USERNAME=os.getenv('XTS_PROXY_USERNAME','').strip()
XTS_PROXY_PASSWORD=os.getenv('XTS_PROXY_PASSWORD','')
XTS_PRODUCT_TYPE=os.getenv('XTS_PRODUCT_TYPE','MIS').upper()
XTS_TIMEOUT_SECONDS=env_int('XTS_TIMEOUT_SECONDS',10)
IC_ENABLED=env_bool('IC_ENABLED',True)
IC_CONSOLE_CHANNELS={x.strip().lower() for x in os.getenv('IC_CONSOLE_CHANNELS','error').split(',') if x.strip()}
TEST_STRIKE_OFFSET_ENABLED=env_bool('TEST_STRIKE_OFFSET_ENABLED',False)
TEST_STRIKE_OFFSET_POINTS=env_int('TEST_STRIKE_OFFSET_POINTS',300)
MASTER_DATA_DIR=Path(os.getenv('MASTER_DATA_DIR',str(BASE_DIR/'data'/'master')))
if not MASTER_DATA_DIR.is_absolute(): MASTER_DATA_DIR=BASE_DIR/MASTER_DATA_DIR
