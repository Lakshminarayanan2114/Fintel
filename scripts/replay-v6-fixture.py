"""Run the accelerated V6 event-time fixture against loopback-only infrastructure."""
import argparse
import os
import subprocess
import sys
import tempfile
import uuid
from pathlib import Path
from urllib.parse import urlsplit

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from fintel_v6.common.settings import BROKER, DSN


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--model-workload',action='store_true',help='Send four additional batches of 12 test articles')
    parser.add_argument('--abrupt-restart',action='store_true',help='Kill the isolated fixture engine process group and recover from its checkpoints')
    parser.add_argument('--negative-correlation',action='store_true',help='Controlled synthetic declining price series with genuinely classified negative test text')
    args=parser.parse_args()
    connection=conninfo_to_dict(DSN)
    loopback={'localhost','127.0.0.1','::1'}
    if (connection.get('host') not in loopback or 'hostaddr' in connection
            or any(urlsplit('//'+broker).hostname not in loopback for broker in BROKER.split(','))):
        parser.error('Set loopback Kafka and PostgreSQL endpoints for this fixture')

    ident=uuid.uuid4().hex[:10]
    dbname=f'fintel_ci_{ident}'
    data=Path(tempfile.mkdtemp(prefix='fintel-ci-fixture-'))
    with psycopg.connect(DSN,autocommit=True) as db:
        db.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(dbname)))
    environment=dict(os.environ,CI='true',FINTEL_CI_FIXTURE='true',FINTEL_V6_DATA=str(data),
                     V6_STOCK_TOPIC=f'fintel-ci-stock-{ident}',V6_NEWS_TOPIC=f'fintel-ci-news-{ident}',
                     DATABASE_URL=make_conninfo(DSN,dbname=dbname),FINTEL_FIXTURE_LOG=str(data/'engine.log'),
                     LIVE_TICK='false',V6_BENCH_FIXTURE=str(args.model_workload).lower(),
                     V6_FIXTURE_ABRUPT=str(args.abrupt_restart).lower(),
                     V6_FIXTURE_NEGATIVE=str(args.negative_correlation).lower(),TZ='UTC',
                     PYSPARK_PYTHON=sys.executable,PYSPARK_DRIVER_PYTHON=sys.executable)
    print(f'Fixture {data} database={dbname}',flush=True)
    return subprocess.run([sys.executable,'scripts/smoke-v6.py'],env=environment,cwd=ROOT).returncode


if __name__=='__main__':
    sys.exit(main())
