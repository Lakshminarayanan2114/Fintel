"""Opt-in integration test using separate database, Kafka topics and checkpoints.
Leaves isolated resources for debugging; never modifies the main V5 dataset.
Run with V5 supervisor stopped and infrastructure running.
"""
import os
import signal
import subprocess
import sys
import time
import uuid
import json
from pathlib import Path
from datetime import timedelta
import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo
from kafka import KafkaProducer
from .settings import DATA,DSN,BROKER,ROOT,now
from .core import stock_event,stable_id
from .infra import ensure_topics

def wait_for(dsn,condition,procs,seconds=900):
    deadline=time.monotonic()+seconds
    while time.monotonic()<deadline:
        if any(p.poll() is not None for p in procs): raise RuntimeError('Smoke stream exited; inspect logs')
        try:
            with psycopg.connect(dsn,options='-c search_path=fintel_v5,public') as c:
                if condition(c): return
        except psycopg.Error: pass
        time.sleep(5)
    raise TimeoutError('Smoke condition timed out; inspect logs')

def main():
    if (DATA/'supervisor.pid').exists(): raise SystemExit('Stop V5 supervisor before smoke test')
    suffix=uuid.uuid4().hex[:10]
    dbname='fintel_smoke_'+suffix
    state=DATA/('smoke-'+suffix)
    state.mkdir()
    stock_topic='fintel-smoke-stock-'+suffix
    news_topic='fintel-smoke-news-'+suffix
    with psycopg.connect(DSN,autocommit=True) as c:
        c.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(dbname)))
    dsn=make_conninfo(DSN,dbname=dbname)
    env={**os.environ,'DATABASE_URL':dsn,'FINTEL_DATA_DIR':str(state),'STOCK_TOPIC':stock_topic,'NEWS_TOPIC':news_topic,'TZ':'Asia/Kolkata','MODEL_DEVICE':'cpu'}
    print('Isolated smoke resources:',dbname,stock_topic,news_topic,state,flush=True)
    subprocess.run([sys.executable,'-m','fintel_v5.db'],env=env,cwd=ROOT,check=True)
    ensure_topics([stock_topic,news_topic])
    procs=[]
    def launch(kind):
        with (state/(kind+'.log')).open('ab') as f:
            p=subprocess.Popen([sys.executable,'-m','fintel_v5.streaming',kind],cwd=ROOT,env=env,stdout=f,stderr=subprocess.STDOUT,start_new_session=True)
        procs.append(p)
        return p
    producer=KafkaProducer(bootstrap_servers=BROKER,acks='all',retries=5)
    try:
        stock=launch('stock')
        news=launch('news')
        fetched=now()
        # A known historical weekday; synthetic data only in isolated smoke database.
        t='2025-02-03T10:00:00+05:30'
        d=stock_event('TCS',t,3500,'fixture','history',fetched.isoformat())
        url='https://example.invalid/fintel-smoke/'+suffix
        a=dict(kind='news',article_id=stable_id('rss',url),headline='TCS and Infosys report higher net profit',description='Synthetic fixture',url=url,source='fixture',published_at=t,fetched_at=fetched.isoformat(),symbols=['TCS','INFY'],category='financial_performance')
        for topic,event in [(stock_topic,d),(stock_topic,d),(news_topic,a),(news_topic,a),(stock_topic,{'kind':'stock','broken':True})]:
            producer.send(topic,value=json.dumps(event).encode()).get(timeout=30)
        def verified(c):
            return c.execute('SELECT count(*) FROM stock_observations').fetchone()[0]==1 and c.execute('SELECT count(*) FROM article_symbols').fetchone()[0]==2 and c.execute('SELECT count(*) FROM news_articles').fetchone()[0]==1 and c.execute('SELECT count(*) FROM dead_letters').fetchone()[0]==1
        wait_for(dsn,verified,procs)
        # Restart only stock worker with existing state, then send a replay.
        stock.terminate()
        stock.wait(timeout=120)
        procs.remove(stock)
        stock=launch('stock')
        producer.send(stock_topic,value=json.dumps(d).encode()).get(timeout=30)
        wait_for(dsn,lambda c: verified(c) and c.execute('SELECT coalesce(sum(stock_repeated),0) FROM audit_batches').fetchone()[0]>=2,procs)
        print('PASS: stock replay, invalid quarantine, news inference, mappings, restart and transactional audit',flush=True)
    finally:
        producer.close(timeout=30)
        for p in procs:
            if p.poll() is None: p.terminate()
        for p in procs:
            try: p.wait(timeout=120)
            except subprocess.TimeoutExpired:
                os.killpg(p.pid,signal.SIGKILL)
                p.wait()
        print('Smoke data retained in isolated resources; inspect logs if failed.',flush=True)

if __name__=='__main__': main()
