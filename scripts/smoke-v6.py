"""Integration fixture for isolated CI containers, never production data."""
import json,os,signal,subprocess,sys,threading,time
from datetime import timedelta
from pathlib import Path
if os.getenv('FINTEL_CI_FIXTURE')!='true' or os.getenv('CI')!='true':
    raise SystemExit('Only run inside the isolated CI fixture environment.')
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient,NewTopic
from psycopg.conninfo import conninfo_to_dict
from fintel_v6.common.settings import BROKER,DATA,DSN,MODE,STOCK_TOPIC,NEWS_TOPIC,flag,now
from fintel_v6.common.db import migrate,execute,query
from fintel_v6.common.outbox import Outbox
from fintel_v6.common.providers import Simulator,stable
from fintel_v6.audit.log import loop
from fintel_v6.gold.provisional import current
if (MODE!='sim' or 'ci-fixture' not in DATA.parent.name
        or not conninfo_to_dict(DSN).get('dbname','').startswith('fintel_ci')
        or not all(t.startswith('fintel-ci-') for t in (STOCK_TOPIC,NEWS_TOPIC))):
    raise SystemExit('Use isolated fixture topics, data directory and PostgreSQL database.')

def retry(fn,seconds=120):
    deadline=time.monotonic()+seconds
    while time.monotonic()<deadline:
        try: return fn()
        except Exception as exc:
            print('Waiting for infrastructure:',type(exc).__name__,flush=True)
            time.sleep(2)
    raise RuntimeError('Infrastructure deadline exceeded')
def topics():
    a=KafkaAdminClient(bootstrap_servers=BROKER)
    try:
        existing=set(a.list_topics())
        new=[NewTopic(x,3,1) for x in (STOCK_TOPIC,NEWS_TOPIC) if x not in existing]
        if new: a.create_topics(new)
    finally: a.close()
retry(migrate); retry(topics)
execute("INSERT INTO securities(symbol,name,nifty50,aliases) VALUES('TESTFIN','Test Finance',true,ARRAY['TESTFIN','Test Finance'])")
stop=threading.Event()
audit=threading.Thread(target=loop,args=(stop,),daemon=True); audit.start()
logpath=Path(os.getenv('FINTEL_FIXTURE_LOG','fintel-ci-engine.log'))
def launch():
    with logpath.open('a') as log:
        return subprocess.Popen([sys.executable,'-m','fintel_v6.engine'],stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
def shutdown(engine):
    if engine.poll() is None:
        engine.terminate()
        try: engine.wait(timeout=120)
        except subprocess.TimeoutExpired:
            os.killpg(engine.pid,signal.SIGKILL); engine.wait()
            raise RuntimeError('Engine graceful shutdown timed out')
    if engine.returncode != 0:
        raise RuntimeError('Engine exited with status '+str(engine.returncode))
engine=launch()
def wait_for(label,condition,seconds=360):
    deadline=time.monotonic()+seconds
    while time.monotonic()<deadline:
        if engine.poll() is not None: raise RuntimeError('Engine exited: '+str(engine.returncode))
        if condition():
            print('PASS',label,flush=True); return
        time.sleep(2)
    raise RuntimeError('Timed out: '+label)
def count(sql):
    return query(sql)[0]['n']
producer=None
try:
    startup_marker='STREAMING QUERIES STARTED'
    wait_for('all streaming queries started',lambda:startup_marker in logpath.read_text(errors='replace'))
    producer=KafkaProducer(bootstrap_servers=BROKER,acks='all',value_serializer=lambda x:json.dumps(x).encode())
    while now().second >= 8:
        time.sleep(1)
    base=now().replace(second=0,microsecond=0)-timedelta(minutes=5)
    sim=Simulator({'open':100,'close':101},42)
    def send(topic,e):
        producer.send(topic,key=e['symbol'].encode(),value=e).get(timeout=15)
    def clock(t):
        for kind,topic in [('stock',STOCK_TOPIC),('news',NEWS_TOPIC)]:
            x=t.isoformat()
            send(topic,dict(kind=kind,symbol='__CLOCK__',event_id=stable(kind,x),article_id=stable(kind,x),event_time=x,published_at=x,fetched_at=x,control=True,mode=MODE))
    ticks=[]
    for i in range(10):
        t=base+timedelta(minutes=1,seconds=i)
        ticks.append(sim.next('TESTFIN','ci',i,t))
        if flag('V6_FIXTURE_NEGATIVE'):
            ticks[-1]['price']=100.0-i
        send(STOCK_TOPIC,ticks[-1])
    clock(base+timedelta(minutes=5))
    wait_for('stock reached PostgreSQL',lambda:count("SELECT count(*) AS n FROM latest_market WHERE symbol='TESTFIN'")==1)
    wait_for('all stock ticks materialized in bars',lambda:count(
        "SELECT coalesce(sum(tick_count),0) AS n FROM market_bars WHERE symbol='TESTFIN'")==10)
    provisional_as_of=base+timedelta(minutes=6)-timedelta(seconds=1)
    before_news=current('TESTFIN',provisional_as_of)
    assert before_news['ticks']==10 and before_news['return_pct'] is not None
    assert before_news['articles']==0 and before_news['mean_sentiment'] is None
    print('PASS provisional price movement without sentiment',flush=True)
    wait_for('news event-time advanced before late article',lambda:count("SELECT count(*) AS n FROM batch_audit WHERE stage='gold_news' AND details->>'watermark' IS NOT NULL AND details->>'watermark' NOT IN ('1970-01-01T00:00:00.000Z','1970-01-01 05:30:00 IST')")>0)
    t=base+timedelta(minutes=1)
    article=dict(kind='news',symbol='TESTFIN',article_id='ci-late-article',headline='Test Finance reports strong quarterly profits',raw_text='Test Finance profits rose strongly',publisher='Reuters',publisher_url='https://www.reuters.com',url='https://www.reuters.com/',published_at=t.isoformat(),fetched_at=(t+timedelta(minutes=4)).isoformat(),control=False)
    if flag('V6_FIXTURE_NEGATIVE'):
        article.update(headline='Test Finance suffers severe quarterly losses and faces bankruptcy',
                       raw_text='Test Finance suffers severe quarterly losses and faces bankruptcy')
    send(NEWS_TOPIC,article)
    article.update(original_url='https://www.reuters.com/fixture',publisher_published_at=t.isoformat(),
                   verified_at=now().isoformat(),news_category='Financial results',delivery_variant='publisher_verified')
    if flag('V6_RSS_DIRECT'):
        article.update(delivery_variant='rss_reported')
    outbox=Outbox('news')
    outbox.put(NEWS_TOPIC,[article],urgent=[article])
    wait_for('priority classification served before Kafka ingestion',lambda:count(
        "SELECT count(*) AS n FROM news WHERE article_id='ci-late-article' AND sentiment IN ('positive','neutral','negative')")==1)
    assert count("SELECT count(*) AS n FROM news_decisions WHERE article_id='ci-late-article' AND source IS NULL")==1
    if flag('V6_RSS_DIRECT'):
        assert count("SELECT count(*) AS n FROM news_publications WHERE article_id='ci-late-article' AND timestamp_source='RSS_REPORTED' AND verified_at IS NULL")==1
        print('PASS direct RSS classification with honest timestamp provenance',flush=True)
    if flag('SEMANTIC_ENABLED',False):
        assert count("""SELECT count(*) AS n FROM news_decisions WHERE article_id='ci-late-article'
                     AND cardinality(embedding)=384 AND model='ProsusAI/finbert'""")==1
    send(NEWS_TOPIC,article)
    wait_for('four-minute-late article claimed by its Bronze delivery',lambda:count(
        "SELECT count(*) AS n FROM news_decisions WHERE article_id='ci-late-article' AND source IS NOT NULL")==1)
    early=current('TESTFIN',base+timedelta(minutes=2))
    assert early['ticks']==10 and early['articles']==0
    provisional=current('TESTFIN',provisional_as_of)
    assert provisional['ticks']==10 and provisional['articles']==1
    assert provisional['mean_sentiment'] is not None
    assert count("SELECT count(*) AS n FROM gold_join WHERE symbol='TESTFIN'")==0
    print('PASS provisional sentiment before watermark and no look-ahead',flush=True)
    if flag('V6_FIXTURE_ABRUPT'):
        os.killpg(engine.pid,signal.SIGKILL)
        engine.wait(timeout=30)
        assert engine.returncode==-signal.SIGKILL
        print('PASS isolated engine forcibly terminated; recovering same checkpoints',flush=True)
    else:
        shutdown(engine)
    previous_starts=logpath.read_text(errors='replace').count(startup_marker)
    engine=launch()
    wait_for('same streaming checkpoints restarted',lambda:logpath.read_text(errors='replace').count(startup_marker)>previous_starts)
    send(STOCK_TOPIC,ticks[-1])
    send(NEWS_TOPIC,article)
    if flag('SEMANTIC_ENABLED',False):
        variant=dict(article,article_id='ci-semantic-article',headline='Test Finance reports strong quarterly profit',
                     publisher='Business Standard',original_url='https://www.business-standard.com/fixture')
        send(NEWS_TOPIC,variant)
        wait_for('MiniLM maps distinct content to its canonical article',lambda:count("""
            SELECT count(*) AS n FROM news_decisions
            WHERE article_id='ci-semantic-article' AND canonical_id='ci-late-article'
              AND prediction IS NULL AND source IS NOT NULL""")==1)
    clock(base+timedelta(minutes=25))
    wait_for('finalized Gold stock windows',lambda:count("SELECT count(*) AS n FROM gold_stock WHERE symbol='TESTFIN'")>0)
    wait_for('five retrospective Gold windows after restart and replay',
             lambda:count("""SELECT count(*) AS n FROM gold_join WHERE symbol='TESTFIN'
                 AND tick_count=10 AND news_count=1 AND avg_sentiment IS NOT NULL""")==5)
    assert count("SELECT count(*) AS n FROM gold_join WHERE symbol='TESTFIN'")==5
    from deltalake import DeltaTable
    columns=['window_start','window_end','tick_count','news_count','avg_sentiment','price_change_pct']
    delta_rows=DeltaTable(str(DATA/'gold'/'joined')).to_pyarrow_table(
        columns=columns,filters=[('symbol','=','TESTFIN')]).to_pylist()
    pg_rows=query("""SELECT window_start,window_end,tick_count,news_count,avg_sentiment,price_change_pct
        FROM gold_join WHERE symbol='TESTFIN' ORDER BY window_start""")
    assert sorted(delta_rows,key=lambda row:row['window_start'])==pg_rows
    if flag('V6_FIXTURE_NEGATIVE'):
        assert all(row['avg_sentiment'] < 0 and row['price_change_pct'] < 0 for row in pg_rows)
        print('PASS negative FinBERT score and declining synthetic prices aligned in five windows',flush=True)
    assert all(row['window_end']-row['window_start']==timedelta(minutes=5) for row in pg_rows)
    assert all(b['window_start']-a['window_start']==timedelta(minutes=1) for a,b in zip(pg_rows,pg_rows[1:]))
    print('PASS finalized Delta and PostgreSQL Gold match on five 5m windows with 1m slides',flush=True)
    assert count("SELECT coalesce(sum(tick_count),0) AS n FROM market_bars WHERE symbol='TESTFIN'")==10
    assert count("SELECT count(*) AS n FROM news WHERE article_id='ci-late-article'")==1
    assert count("SELECT count(*) AS n FROM news WHERE symbol='TESTFIN'")==1
    wait_for('exact duplicate counted by Silver',lambda:count("""
        SELECT coalesce(sum(exact_duplicates),0) AS n FROM batch_audit
        WHERE stage='silver_news' AND status='SUCCESS'""")==1)
    if flag('V6_BENCH_FIXTURE'):
        execute("INSERT INTO securities(symbol,name,aliases) VALUES('COSTFIN','Cost Finance',ARRAY['COSTFIN','Cost Finance'])")
        for block in range(4):
            for offset in range(12):
                ident=12*block+offset
                headline=f'Cost Finance reports quarterly earnings of {1000+ident} crore'
                sample=dict(article,symbol='COSTFIN',article_id=f'cost-{ident}',headline=headline,
                            url=f'https://www.reuters.com/fixture/{ident}',
                            original_url=f'https://www.reuters.com/fixture/{ident}')
                send(NEWS_TOPIC,sample)
            wait_for(f'controlled model workload block {block+1}',lambda:count(
                "SELECT count(*) AS n FROM news WHERE symbol='COSTFIN'")==12*(block+1))
    print('INTEGRATION PASSED: Kafka -> Bronze -> Silver -> Gold -> PostgreSQL',flush=True)
finally:
    if producer: producer.close(timeout=5)
    try:
        shutdown(engine)
    finally:
        stop.set(); audit.join(timeout=5)
