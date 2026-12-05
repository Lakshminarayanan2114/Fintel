import logging,signal,threading
from .common.settings import log_setup
from .common.spark import session
from .bronze import job as bronze
from .silver import stock,news
from .gold import job as gold,serving
from .audit.progress import Progress
LOG=logging.getLogger(__name__)
def main():
    log_setup(); stop=threading.Event()
    def install_handlers():
        for sig in (signal.SIGTERM,signal.SIGINT):
            signal.signal(sig,lambda *_:stop.set())
    install_handlers()
    s=session()
    # SparkContext installs its own SIGINT handler during construction.
    install_handlers()
    listener=Progress(); s.streams.addListener(listener)
    queries=[]
    try:
        for start in (lambda: [bronze.start(s,'stock'),bronze.start(s,'news')],
                      lambda: stock.start(s),lambda: [news.start(s)],
                      lambda: gold.start(s),lambda: serving.all_queries(s)):
            if stop.is_set(): return
            queries.extend(start())
        LOG.info('=========== ALL %d STREAMING QUERIES STARTED ===========',len(queries))
        while not stop.wait(1):
            for q in queries:
                if not q.isActive:
                    raise RuntimeError('Streaming query stopped: '+q.name+' '+str(q.exception()))
    finally:
        try:
            active=s.streams.active
        except Exception:
            active=[]
            LOG.warning('Spark gateway unavailable during cleanup')
        for q in reversed(active):
            try: q.stop()
            except Exception: LOG.exception('Query stop failed: %s',q.name)
        try: s.stop()
        except Exception: LOG.exception('Spark shutdown failed')
if __name__=='__main__': main()
