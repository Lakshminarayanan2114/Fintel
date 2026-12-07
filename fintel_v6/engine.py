import logging,signal,threading,subprocess,os
from .common.settings import log_setup, flag, DATA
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
    workers=[]
    errors=[]
    hybrid=flag('V6_HYBRID')
    def worker(fn,*args):
        def run():
            try: fn(*args,stop)
            except Exception as exc:
                LOG.exception('Hybrid worker failed')
                errors.append(exc)
                stop.set()
        thread=threading.Thread(target=run,daemon=True)
        workers.append(thread)
        thread.start()
    try:
        from .silver import committed_files
        file_source=flag('V6_COMMITTED_FILE_SOURCE')
        if file_source and not hybrid:
            raise RuntimeError('Committed file source requires hybrid Bronze')
        if not file_source and any((DATA/'checkpoints'/('committed_files_'+k)/'state.json').exists() for k in ('stock','news')):
            raise RuntimeError('File-source checkpoints exist: retain V6_COMMITTED_FILE_SOURCE=true')
        if hybrid:
            from .bronze import incremental as raw
            from .gold import incremental as projection
            for kind in ('stock','news'):
                raw.initialize(kind)
            if file_source:
                for kind in ('stock','news'):
                    committed_files.initialize(kind)
                for kind in ('stock','news'):
                    worker(committed_files.run,kind)
            for kind in ('stock','news'):
                worker(raw.run,kind)
        elif any((DATA/'checkpoints'/name/'state.json').exists() for name in
                 ('bronze_stock_python','bronze_news_python','serving_stock_python')):
            raise RuntimeError('Hybrid checkpoint exists: use V6_HYBRID=true; old Spark cursors are stale')
        LOG.info('PREPARE Silver news before starting streaming jobs')
        start_news=news.prepare(s, stop)
        if errors: raise RuntimeError('Hybrid startup failed') from errors[0]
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
        if hybrid:
            starters=starters[2:5]
        for pool,start in starters:
            if errors: raise RuntimeError('Hybrid startup failed') from errors[0]
            if stop.is_set(): return
            with scheduler_pool(s,pool):
                queries.extend(start())
        if hybrid:
            for kind,path in (('stock',DATA/'silver'/'stock'),('news',DATA/'silver'/'news'),
                              ('gold_stock',DATA/'gold'/'stock'),('gold_join',DATA/'gold'/'joined')):
                worker(projection.run_source,kind,path)
            if flag('V6_RECENT_SILVER_QUOTES'):
                worker(projection.run_recent_quotes,DATA/'silver'/'stock')
        LOG.info('=========== ALL %d STREAMING QUERIES STARTED ===========',len(queries))
        if flag('V6_START_PRODUCERS_AFTER_ENGINE') and os.getenv('FINTEL_RUN_ID'):
            from .bronze.incremental import atomic_json
            atomic_json(DATA/'engine-ready.json',{'run_id':os.environ['FINTEL_RUN_ID']})
        while not stop.wait(1):
            for q in queries:
                if not q.isActive:
                    raise RuntimeError('Streaming query stopped: '+q.name+' '+str(q.exception()))
        if errors:
            raise RuntimeError('Hybrid worker failed') from errors[0]
    except Exception:
        LOG.error('Engine failure; JVM process return code: %s',proc.poll() if proc is not None else 'unknown')
        raise
    finally:
        stop.set()
        for thread in workers:
            thread.join(timeout=15)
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
