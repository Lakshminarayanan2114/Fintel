"""Create a separate full-load simulation environment without touching existing data."""
import os
import shlex
import sys
import uuid
from pathlib import Path
import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo, conninfo_to_dict
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from fintel_v6.common.settings import DSN, ROOT

def main():
    ident=uuid.uuid4().hex[:10]
    database='fintel_load_'+ident
    path=ROOT/'.fintel-load-tests'/ident
    envfile=Path.home()/'fintel-logs'/'incremental-load.env'
    if envfile.exists():
        raise SystemExit('Environment already exists: '+str(envfile)+'; reuse it or explicitly move it before creating a new trial')
    if conninfo_to_dict(DSN).get('host') not in ('localhost','127.0.0.1','::1'):
        raise SystemExit('Use loopback PostgreSQL for isolated load test')
    with psycopg.connect(DSN,autocommit=True) as c:
        c.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(database)))
    envfile.parent.mkdir(parents=True,exist_ok=True)
    values=dict(DATABASE_URL=make_conninfo(DSN,dbname=database),
                FINTEL_V6_DATA=str(path),V6_STOCK_TOPIC='fintel-load-stock-'+ident,
                V6_NEWS_TOPIC='fintel-load-news-'+ident,V6_RUN_MODE='sim',LIVE_TICK='false',
                V6_COMMITTED_FILE_SOURCE='true',V6_FINBERT_BATCH_WARMUP='true',
                HF_HUB_OFFLINE='1',SEMANTIC_ENABLED='false',ACTIVE_LIMIT='51',
                V6_EXTERNAL_INFRA='true',STREAMLIT_PORT='8502',
                V6_EXCLUSIVE_DELTA_WRITER='false',
                PYTHON_BRONZE_BATCH_SECONDS='0.25',TRIGGER_SECONDS='0.5',
                GOLD_TRIGGER_SECONDS='30',STOCK_REJECT_TRIGGER_SECONDS='120')
    fd=os.open(envfile,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
    with os.fdopen(fd,'w') as f:
        for key,value in values.items():
            f.write('export '+key+'='+shlex.quote(value)+'\n')
    print('Created isolated trial database:',database)
    print('Data directory:',path)
    print('Source environment file:',envfile)

if __name__=='__main__':
    main()
