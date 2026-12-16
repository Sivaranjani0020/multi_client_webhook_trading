"""config_manager,py"""
import os
from pathlib import Path
from dotenv import load_dotenv
BASE_DIR=Path(__file__).resolve().parent
load_dotenv(BASE_DIR/'.env')
HOST=os.getenv('MANAGER_HOST','0.0.0.0')
PORT=int(os.getenv('MANAGER_PORT','8000'))
SHARED_DATABASE=Path(os.getenv('DATABASE_PATH',str(BASE_DIR/'data'/'webhook_trading.db')))
if not SHARED_DATABASE.is_absolute(): SHARED_DATABASE=BASE_DIR/SHARED_DATABASE
MANAGER_DB=SHARED_DATABASE
ADMIN_USERNAME=os.getenv('ADMIN_USERNAME','admin')
ADMIN_PASSWORD=os.getenv('ADMIN_PASSWORD','')
FLASK_SECRET=os.getenv('FLASK_SECRET','')

WEBHOOK_SECRET=os.getenv('WEBHOOK_SECRET','')
LIVE_TRADING_ENABLED=os.getenv('LIVE_TRADING_ENABLED','false').lower() in {'1','true','yes','on'}
XTS_ROOT=os.getenv('XTS_ROOT','https://secure.aetramtrades.in')
XTS_SOURCE=os.getenv('XTS_SOURCE','WEBAPI')
XTS_PRODUCT_TYPE=os.getenv('XTS_PRODUCT_TYPE','MIS').upper()
XTS_TIMEOUT_SECONDS=os.getenv('XTS_TIMEOUT_SECONDS','10')
MARKETABLE_LIMIT_BUFFER=os.getenv('MARKETABLE_LIMIT_BUFFER','0.50')
ORDER_POLL_SECONDS=os.getenv('ORDER_POLL_SECONDS','1')
ORDER_WAIT_SECONDS=os.getenv('ORDER_WAIT_SECONDS','3600')
TIMEZONE=os.getenv('TIMEZONE','Asia/Kolkata')
WORKER_INTERNAL_SECRET=os.getenv('WORKER_INTERNAL_SECRET','')
