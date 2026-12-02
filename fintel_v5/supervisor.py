"""Linux Codespaces supervisor. Never kills unrelated processes or deletes state."""
import fcntl
import logging
import os
import signal
import subprocess
import sys
import threading
import time
from .settings import DATA,ROOT,log_setup
from .health import heartbeat
LOG=logging.getLogger(__name__)
STOP=threading.Event()
SERVICES={
    'stock-stream':['-m','fintel_v5.streaming','stock'],
    'news-stream':['-m','fintel_v5.streaming','news'],
    'stock-producer':['-m','fintel_v5.producer','stock'],
    'news-producer':['-m','fintel_v5.producer','news'],
    'dashboard':['-m','streamlit','run','fintel_v5/dashboard.py','--server.address=0.0.0.0','--server.port=8501']
}

def launch(name,args):
    logs=DATA/'logs'
    logs.mkdir(exist_ok=True)
    with (logs/(name+'.log')).open('ab',buffering=0) as out:
        p=subprocess.Popen([sys.executable,*args],cwd=ROOT,stdout=out,stderr=subprocess.STDOUT,start_new_session=True,env={**os.environ,'TZ':'Asia/Kolkata','PYTHONUNBUFFERED':'1'})
    heartbeat(name,'starting',child_pid=p.pid)
    LOG.info('Started %s pid=%s',name,p.pid)
    return p

def stop_processes(procs,names,timeout):
    for name in names:
        p=procs.get(name)
        if p and p.poll() is None:
            # Ask Python to stop first, allowing Spark and Kafka to close.
            p.terminate()
    end=time.monotonic()+timeout
    for name in names:
        p=procs.get(name)
        if not p: continue
        try: p.wait(timeout=max(0,end-time.monotonic()))
        except subprocess.TimeoutExpired:
            LOG.warning('%s exceeded graceful timeout; stopping process group; committed state retained',name)
            try: os.killpg(p.pid,signal.SIGTERM)
            except ProcessLookupError: pass
            try: p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                try: os.killpg(p.pid,signal.SIGKILL)
                except ProcessLookupError: pass
                p.wait()
        heartbeat(name,'stopped')

def main():
    log_setup()
    lock=(DATA/'supervisor.lock').open('a+')
    try: fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    except BlockingIOError: raise SystemExit('V5 supervisor is already running')
    for sig in (signal.SIGTERM,signal.SIGINT): signal.signal(sig,lambda *_:STOP.set())
    pidfile=DATA/'supervisor.pid'
    pidfile.write_text(str(os.getpid()))
    procs={}
    attempts={}
    next_retry={}
    try:
        for name,args in SERVICES.items():
            if STOP.is_set(): break
            procs[name]=launch(name,args)
            attempts[name]=0
        while not STOP.wait(3):
            states={}
            for name,args in SERVICES.items():
                p=procs.get(name)
                if p and p.poll() is None:
                    states[name]={'pid':p.pid,'status':'running'}
                    if name=='dashboard': heartbeat(name,'running',child_pid=p.pid)
                    continue
                if name not in next_retry:
                    attempts[name]=attempts.get(name,0)+1
                    next_retry[name]=time.monotonic()+min(120,5*2**min(attempts[name],5))
                    heartbeat(name,'failed',exit_code=p.returncode if p else None,detail='See service log')
                    LOG.warning('%s exited; retry scheduled',name)
                states[name]={'status':'restarting'}
                if time.monotonic()>=next_retry[name]:
                    procs[name]=launch(name,args)
                    next_retry.pop(name,None)
            heartbeat('supervisor','running',services=states)
    finally:
        # Stop collectors before consumers. Checkpoints/outboxes retain unfinished work.
        stop_processes(procs,['stock-producer','news-producer'],90)
        stop_processes(procs,['stock-stream','news-stream'],90)
        stop_processes(procs,['dashboard'],15)
        heartbeat('supervisor','stopped')
        pidfile.unlink(missing_ok=True)
        lock.close()

if __name__=='__main__': main()
