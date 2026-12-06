import os
import threading
from pathlib import Path
from contextlib import contextmanager
import psycopg
from psycopg import sql
from psycopg.rows import dict_row
from .settings import DSN, SCHEMA, flag

_POOL = None
_POOL_LOCK = threading.Lock()
def pool():
    global _POOL
    with _POOL_LOCK:
        if _POOL is None:
            from psycopg_pool import ConnectionPool
            _POOL = ConnectionPool(DSN, min_size=0, max_size=int(os.getenv('V6_DB_POOL_SIZE','6')),
                                   timeout=4, max_idle=60, open=True,
                                   kwargs=dict(connect_timeout=4,row_factory=dict_row,options='-c timezone=Asia/Kolkata'))
        return _POOL
@contextmanager
def connect():
    if not DSN: raise RuntimeError('Set DATABASE_URL in .env.v6')
    connection = pool().connection() if flag('V6_DB_POOL') else psycopg.connect(DSN,connect_timeout=4,row_factory=dict_row,options='-c timezone=Asia/Kolkata')
    with connection as c:
        c.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(SCHEMA)))
        yield c
def migrate():
    if not DSN: raise RuntimeError('Set DATABASE_URL in .env.v6')
    with psycopg.connect(DSN,connect_timeout=4) as c:
        c.execute(sql.SQL('CREATE SCHEMA IF NOT EXISTS {}').format(sql.Identifier(SCHEMA)))
        c.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(SCHEMA)))
        c.execute(Path(__file__).with_name('schema.sql').read_text())
def query(statement,args=()):
    with connect() as c: return c.execute(statement,args).fetchall()
def execute(statement,args=()):
    with connect() as c: c.execute(statement,args)
