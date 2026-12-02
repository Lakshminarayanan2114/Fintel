from pathlib import Path
import psycopg
from .settings import DSN

def connect():
    return psycopg.connect(DSN, options='-c timezone=Asia/Kolkata -c search_path=fintel_v5,public',connect_timeout=10)

def migrate():
    with connect() as c:
        c.execute('SELECT pg_advisory_xact_lock(52312005)')
        c.execute('CREATE SCHEMA IF NOT EXISTS fintel_v5')
        c.execute('CREATE TABLE IF NOT EXISTS fintel_v5.schema_migrations(version integer PRIMARY KEY, applied_at timestamptz DEFAULT now())')
        for version,filename in ((1,'schema.sql'),(2,'migration_002.sql')):
            if not c.execute('SELECT 1 FROM fintel_v5.schema_migrations WHERE version=%s',(version,)).fetchone():
                c.execute(Path(__file__).with_name(filename).read_text())
                c.execute('INSERT INTO fintel_v5.schema_migrations(version) VALUES(%s)',(version,))
        expected={'stock_observations':{'event_id','event_time','price','available_at'},'news_articles':{'published_at','available_at','embedding'},'audit_batches':{'checkpoint_id','batch_id','kafka_records'},'stock_metrics':{'window_start','window_end','observation_count'}}
        for table,columns in expected.items():
            actual={r[0] for r in c.execute("SELECT column_name FROM information_schema.columns WHERE table_schema='fintel_v5' AND table_name=%s",(table,))}
            if not columns<=actual: raise RuntimeError('Schema mismatch: '+table)

if __name__=='__main__':
    migrate()
