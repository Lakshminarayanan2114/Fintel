import logging,signal,threading,subprocess
from .common.settings import log_setup
from .common.spark import session,scheduler_pool
from .bronze import job as bronze
from .silver import stock,news
from .gold import job as gold,serving
from .audit.progress import Progress
LOG=logging.getLogger(__name__)
def main():
    log_setup(); stop=threading.Event()
    logging.getLogger('py4j').setLevel(logging.WARNING)
    def install_handlers():
        for sig in (signal.SIGTERM,signal.SIGINT)+((signal.SIGBREAK,) if hasattr(signal,'SIGBREAK') else ()):
            signal.signal(sig,lambda *_:stop.set())
    install_handlers()
    if stop.is_set(): return
    s=session(); install_handlers()
    proc=getattr(s.sparkContext._gateway,'proc',None)
    listener=Progress(); s.streams.addListener(listener)
    queries=[]
    try:
        LOG.info('PREPARE Silver news before starting streaming jobs')
        start_news=news.prepare(s, stop)
        if stop.is_set(): return
        starters = (
            ('stock_path',lambda: [bronze.start(s,'stock')]),
            ('news_path',lambda: [bronze.start(s,'news')]),
            ('stock_path',lambda: stock.start(s)),
            ('news_path',lambda: [start_news()]),
            ('background',lambda: gold.start(s)),
            ('stock_path',lambda: [serving.start_stock(s)]),
            ('background',lambda: [serving.combined(s)]),
        )
        for pool,start in starters:
            if stop.is_set(): return
            with scheduler_pool(s,pool):
                queries.extend(start())
        LOG.info('=========== ALL %d STREAMING QUERIES STARTED ===========',len(queries))
        while not stop.wait(1):
            for q in queries:
                if not q.isActive:
                    raise RuntimeError('Streaming query stopped: '+q.name+' '+str(q.exception()))
    except Exception:
        LOG.error('Engine failure; JVM process return code: %s',proc.poll() if proc is not None else 'unknown')
        raise
    finally:
        if proc is not None and proc.poll() is not None:
            LOG.error('JVM already exited with code %s; skipping gateway cleanup',proc.returncode)
        else:
            try: active=s.streams.active
            except Exception:
                active=[]
                LOG.warning('Spark gateway unavailable during cleanup')
            for q in reversed(active):
                try: q.stop()
                except Exception:
                    LOG.warning('Query stop failed; gateway may have exited')
                    if proc is not None and proc.poll() is not None: break
            if proc is None or proc.poll() is None:
                try: s.stop()
                except Exception: LOG.warning('Spark shutdown failed; gateway unavailable')
            if proc is not None and proc.poll() is not None:
                LOG.info('JVM process exit code: %s',proc.returncode)
if __name__=='__main__': main()
