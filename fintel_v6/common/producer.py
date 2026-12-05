"""Independent stock/news processes. New subscriptions bypass the 600s timer."""
import argparse,concurrent.futures,logging,os,signal,threading,time,uuid
from .settings import LIVE,MODE,STOCK_TOPIC,NEWS_TOPIC,NEWS_INTERVAL,now,session_open,log_setup
from .nse import refresh,active
from .providers import Simulator,reference,live_quote,stable
from .news import fetch
from .outbox import Outbox
from .db import execute
from ..audit.log import record
LOG=logging.getLogger(__name__)
def status(symbol,kind,state,detail=''):
    try: execute("""INSERT INTO provider_status VALUES(%s,%s,%s,%s,now())
        ON CONFLICT(symbol,kind) DO UPDATE SET status=excluded.status,detail=excluded.detail,updated_at=now()""",(symbol,kind,state,detail))
    except Exception: LOG.warning('Provider status unavailable')
def fetch_stock(row):
    if LIVE:
        return live_quote(row)
    return reference(row['symbol'])
def run(kind,stop):
    out=Outbox(kind); sender=threading.Thread(target=out.send_loop,args=(stop,),daemon=True); sender.start()
    topic=STOCK_TOPIC if kind=='stock' else NEWS_TOPIC
    # Separate reserved priority workers keep new searches out of NIFTY prefetch backlog.
    normal=concurrent.futures.ThreadPoolExecutor(max_workers=4)
    priority=concurrent.futures.ThreadPoolExecutor(max_workers=2)
    jobs={}; last={}; seen_request={}; cache={}; seq={}; rows=[]; last_registry=0; last_sub=0; last_clock=0
    tick_at=time.monotonic(); run_id=uuid.uuid4().hex; next_registry=0
    try:
        while not stop.is_set():
            mono=time.monotonic()
            if mono>=next_registry and kind=='news':
                try: refresh()
                except Exception: LOG.exception('Registry refresh failed')
                next_registry=mono+3600
            if mono-last_sub>=1:
                try: rows=active()
                except Exception: LOG.warning('Subscription refresh failed; cached active list retained')
                last_sub=mono
            active_symbols={r['symbol'] for r in rows}
            for symbol in list(cache):
                if symbol not in active_symbols: cache.pop(symbol,None)
            for symbol,(future,request,started,perf) in list(jobs.items()):
                if not future.done(): continue
                del jobs[symbol]; last[symbol]=mono; seen_request[symbol]=request
                try:
                    result=future.result()
                    if kind=='news':
                        out.put(topic,result)
                        status(symbol,kind,'FETCHED',str(len(result))+' RSS entries')
                        record('provider_news','provider-news-'+symbol,int(time.time()*1000),started,perf,input_count=len(result),output_count=len(result))
                    elif LIVE:
                        old=cache.get(symbol)
                        if old and result['timestamp_quality']=='fetch' and old['source']==result['source'] and old['price']==result['price']:
                            result['event_id']=old['event_id']; result['event_time']=old['event_time']
                        elif result['timestamp_quality']=='fetch':
                            result['event_id']=stable(result['event_id'],result['fetched_at'])
                        cache[symbol]=result
                        status(symbol,kind,'LIVE_QUOTE',result['source'])
                    elif symbol not in cache:
                        cache[symbol]=Simulator(result,int(stable(run_id,symbol)[:12],16))
                        status(symbol,kind,'SIMULATING','previous close='+str(result['close']))
                except Exception as exc:
                    status(symbol,kind,'UNAVAILABLE',type(exc).__name__)
                    record('provider_'+kind,'provider-'+kind+'-'+symbol,int(time.time()*1000),started,perf,status='FAILED',error=type(exc).__name__)
            interval=NEWS_INTERVAL if kind=='news' else float(os.getenv('LIVE_POLL_SECONDS','10')) if LIVE else 86400
            # Cap queued fetches: prioritize new requests over scheduled refresh.
            for row in rows:
                sym=row['symbol']; request=row['requested_at']
                urgent=(sym in seen_request and request>seen_request[sym]) or (not row['nifty50'] and sym not in seen_request)
                if sym in jobs or (not urgent and mono-last.get(sym,-1e9)<interval): continue
                if kind=='stock' and not LIVE and sym in cache: continue
                if len(jobs)>=6 and not urgent: continue
                if len(jobs)>=8: break
                fn=fetch if kind=='news' else fetch_stock
                jobs[sym]=((priority if urgent else normal).submit(fn,row),request,now(),time.perf_counter())
            if kind=='stock' and mono>=tick_at:
                t=now(); events=[]
                for sym,state in list(cache.items()):
                    if sym not in active_symbols: continue
                    seq[sym]=seq.get(sym,0)+1
                    if LIVE:
                        # 100ms publication of a cached observation, not new trades.
                        # Silver removes repeated observation IDs.
                        event=dict(state)
                        event['snapshot']=True
                    else:
                        event=state.next(sym,run_id,seq[sym],t)
                    event['publication_id']=stable(run_id,sym,seq[sym])
                    event['published_at']=t.isoformat()
                    events.append(event)
                if events: out.put(topic,events)
                tick_at=max(tick_at+.1,time.monotonic())
            if mono-last_clock>=10:
                t=now().isoformat()
                out.put(topic,[dict(kind=kind,symbol='__CLOCK__',event_id=stable(run_id,t),article_id=stable(run_id,t),event_time=t,published_at=t,fetched_at=t,control=True,mode=MODE)])
                last_clock=mono
            stop.wait(.02 if kind=='stock' else .1)
    finally:
        normal.shutdown(wait=False,cancel_futures=True); priority.shutdown(wait=False,cancel_futures=True)
        sender.join(timeout=15)
def main():
    p=argparse.ArgumentParser(); p.add_argument('kind',choices=['stock','news']); a=p.parse_args()
    log_setup(); stop=threading.Event()
    for sig in (signal.SIGINT,signal.SIGTERM): signal.signal(sig,lambda *_:stop.set())
    run(a.kind,stop)
if __name__=='__main__': main()
