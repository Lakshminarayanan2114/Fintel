from pathlib import Path
import psycopg
from .settings import DSN

def connect():
    return psycopg.connect(DSN, options='-c timezone=Asia/Kolkata -c search_path=fintel_v5,public')

def migrate():
    with connect() as c:
        c.execute('SELECT pg_advisory_xact_lock(52312005)')
        c.execute('CREATE SCHEMA IF NOT EXISTS fintel_v5')
        c.execute('CREATE TABLE IF NOT EXISTS fintel_v5.schema_migrations(version integer PRIMARY KEY, applied_at timestamptz DEFAULT now())')
        if not c.execute('SELECT 1 FROM fintel_v5.schema_migrations WHERE version=1').fetchone():
            c.execute(Path(__file__).with_name('schema.sql').read_text())
            c.execute('INSERT INTO fintel_v5.schema_migrations(version) VALUES(1)')

if __name__=='__main__':
    migrate()
