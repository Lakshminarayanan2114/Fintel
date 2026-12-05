import logging,signal,threading,time
from .common.settings import log_setup
from .common.spark import session
from .bronze import job as bronze
from .silver import stock,news
from .gold import job as gold,serving
from .audit.progress import Progress
LOG=logging.getLogger(__name__)
def main():
    log_setup(); stop=threading.Event()
    for sig in (signal.SIGTERM,signal.SIGINT): signal.signal(sig,lambda *_:stop.set())
    s=session(); listener=Progress(); s.streams.addListener(listener); queries=[]
    try:
        # Warm NLP before starting the full workload. Single Spark context.
        queries.extend([bronze.start(s,'stock'),bronze.start(s,'news')])
        queries.extend(stock.start(s))
        queries.append(news.start(s))
        queries.extend(gold.start(s))
        queries.extend(serving.all_queries(s))
        LOG.info('=========== ALL %d STREAMING QUERIES STARTED ===========',len(queries))
        while not stop.wait(1):
            for q in queries:
                if not q.isActive:
                    raise RuntimeError('Streaming query stopped: '+q.name+' '+str(q.exception()))
    finally:
        for q in reversed(queries):
            try: q.stop()
            except Exception: LOG.exception('Query stop failed')
        s.stop()
if __name__=='__main__': main()
