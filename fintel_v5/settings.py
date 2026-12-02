import os, logging
from pathlib import Path
from datetime import datetime, time
from zoneinfo import ZoneInfo
from urllib.parse import quote
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / '.env.v5')
IST = ZoneInfo('Asia/Kolkata')
DATA = Path(os.getenv('FINTEL_DATA_DIR',str(ROOT / '.fintel-v5'))).resolve()
DATA.mkdir(parents=True,exist_ok=True)
BROKER = os.getenv('KAFKA_BROKER','127.0.0.1:9092')
STOCK_TOPIC = os.getenv('STOCK_TOPIC','fintel-v5-stocks')
NEWS_TOPIC = os.getenv('NEWS_TOPIC','fintel-v5-news')
DSN = os.getenv('DATABASE_URL') or ('postgresql://' + quote(os.getenv('POSTGRES_USER','fintel'),safe='') + ':' + quote(os.getenv('POSTGRES_PASSWORD',''),safe='') + '@127.0.0.1:5432/' + quote(os.getenv('POSTGRES_DB','fintel'),safe=''))

def now():
    return datetime.now(IST)

def parse_time(value):
    dt = datetime.fromisoformat(str(value).replace('Z','+00:00'))
    if dt.tzinfo is None:
        raise ValueError('Timestamp missing timezone')
    return dt.astimezone(IST)

def session_open(dt):
    dt = dt.astimezone(IST)
    holidays = {x.strip() for x in os.getenv('NSE_HOLIDAYS','').split(',') if x.strip()}
    return dt.weekday() < 5 and dt.date().isoformat() not in holidays and time(9,15) <= dt.time() < time(15,30)

def log_setup():
    class ISTFormatter(logging.Formatter):
        def formatTime(self, record, datefmt=None):
            return datetime.fromtimestamp(record.created, IST).isoformat(timespec='milliseconds')
    handler = logging.StreamHandler()
    handler.setFormatter(ISTFormatter('%(asctime)s %(levelname)s %(name)s %(message)s'))
    logging.basicConfig(level=logging.INFO, handlers=[handler],force=True)
