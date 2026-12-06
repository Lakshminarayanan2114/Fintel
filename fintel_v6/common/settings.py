import os
import logging
from pathlib import Path
from datetime import datetime, time, timezone
from zoneinfo import ZoneInfo
from dotenv import load_dotenv

ROOT=Path(__file__).resolve().parents[2]
load_dotenv(ROOT/'.env.v6')
def flag(key,default=False):
    return os.getenv(key,str(default)).strip().lower() in ('1','true','yes','on')
LIVE=flag('LIVE_TICK')
MODE='live' if LIVE else 'sim'
IST=ZoneInfo('Asia/Kolkata')
DATA=Path(os.getenv('FINTEL_V6_DATA',str(ROOT/'.fintel-v6'))).resolve()/MODE
DATA.mkdir(parents=True,exist_ok=True)
BROKER=os.getenv('KAFKA_BROKER','127.0.0.1:9092')
# Exact spec names for live; isolated simulation topics.
STOCK_TOPIC=os.getenv('V6_STOCK_TOPIC','market-ticks' if LIVE else 'market-ticks-sim')
NEWS_TOPIC=os.getenv('V6_NEWS_TOPIC','raw-news-events' if LIVE else 'raw-news-events-sim')
SCHEMA='fintel_v6_'+MODE
DSN=os.getenv('DATABASE_URL','')
RUN=os.getenv('FINTEL_RUN_ID','manual')
PARTITIONS=int(os.getenv('KAFKA_PARTITIONS','3'))
ACTIVE_LIMIT=max(51,int(os.getenv('ACTIVE_LIMIT','55')))
NEWS_INTERVAL=600
TICK_INTERVAL=.1
SILVER_LIMIT_MS=2000
def now():
    return datetime.now(timezone.utc)
def parse_time(value):
    t=datetime.fromisoformat(str(value).replace('Z','+00:00'))
    if t.tzinfo is None: raise ValueError('timezone required')
    return t.astimezone(timezone.utc)
def session_open(t):
    t=t.astimezone(IST)
    return t.weekday()<5 and t.date().isoformat() not in os.getenv('NSE_HOLIDAYS','').split(',') and time(9,15)<=t.time()<time(15,30)
def log_setup():
    class Formatter(logging.Formatter):
        def formatTime(self,record,datefmt=None):
            return datetime.fromtimestamp(record.created,IST).strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]+' IST'
    h=logging.StreamHandler()
    h.setFormatter(Formatter('%(asctime)s %(levelname)s %(name)s %(message)s'))
    logging.basicConfig(level=logging.INFO,handlers=[h],force=True)
