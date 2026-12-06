"""Daily official registry and dynamically prioritized subscriptions."""
import csv, io, logging, time
from pathlib import Path
import requests
from .db import connect,query
from .settings import DATA,ACTIVE_LIMIT,IST,now
LOG=logging.getLogger(__name__)
EQUITIES='https://archives.nseindia.com/content/equities/EQUITY_L.csv'
NIFTY='https://www.niftyindices.com/IndexConstituent/ind_nifty50list.csv'
def download(url):
    r=requests.get(url,headers={'User-Agent':'Mozilla/5.0'},timeout=(4,12))
    r.raise_for_status()
    return r.content.decode('utf-8-sig')
def rows(text):
    return [{k.strip().upper():v.strip() for k,v in x.items() if k and v is not None} for x in csv.DictReader(io.StringIO(text))]
def refresh(force=False):
    stamp=DATA/'registry-date'
    today=now().astimezone(IST).date().isoformat()
    if not force and stamp.exists() and stamp.read_text()==today and query('SELECT symbol FROM securities LIMIT 1'): return
    try:
        equities=rows(download(EQUITIES))
        nifty=rows(download(NIFTY))
        names={x['SYMBOL'] for x in nifty if x.get('SYMBOL')}
        data=[(x['SYMBOL'],x['NAME OF COMPANY'],x.get('ISIN NUMBER'),x['SYMBOL'] in names,[x['SYMBOL'],x['NAME OF COMPANY']]) for x in equities if x.get('SYMBOL') and x.get('NAME OF COMPANY')]
        if len(data)<500 or len(names)!=50 or not names.issubset({item[0] for item in data}):
            raise ValueError('registry download incomplete')
        with connect() as c:
            c.execute('UPDATE securities SET listed=false,nifty50=false')
            with c.cursor() as cur:
                cur.executemany("""INSERT INTO securities(symbol,name,isin,nifty50,aliases) VALUES(%s,%s,%s,%s,%s)
                    ON CONFLICT(symbol) DO UPDATE SET name=excluded.name,isin=excluded.isin,nifty50=excluded.nifty50,aliases=excluded.aliases,listed=true,updated_at=now()""",data)
            c.execute("""INSERT INTO subscriptions(symbol,pinned) SELECT symbol,true FROM securities WHERE nifty50 AND listed
                ON CONFLICT(symbol) DO UPDATE SET pinned=true""")
            c.execute('UPDATE subscriptions SET pinned=false WHERE symbol IN (SELECT symbol FROM securities WHERE NOT nifty50)')
        stamp.write_text(today)
        LOG.info('REGISTRY READY equities=%s nifty=%s',len(data),len(names))
    except Exception:
        if not query('SELECT symbol FROM securities WHERE listed LIMIT 1'): raise
        LOG.exception('Registry refresh failed; keeping previous successful list')
def active():
    # Recent user requests outrank the default NIFTY 50 prefetch; existing
    # selected symbols remain active for 30 minutes. No new Spark jobs.
    return query("""SELECT s.symbol,s.name,s.aliases,s.nifty50,t.requested_at,(t.lease_until>now()) AS leased
        FROM subscriptions t JOIN securities s USING(symbol)
        WHERE s.listed AND (s.nifty50 OR (t.active AND t.lease_until>now()))
        ORDER BY s.nifty50 DESC,t.requested_at DESC,s.symbol LIMIT %s""",(ACTIVE_LIMIT,))
def subscribe(symbol):
    with connect() as c:
        row=c.execute('SELECT symbol FROM securities WHERE symbol=%s AND listed',(symbol,)).fetchone()
        if not row: raise ValueError('Unknown NSE security')
        c.execute("""INSERT INTO subscriptions(symbol,lease_until) VALUES(%s,now()+interval '30 minutes')
           ON CONFLICT(symbol) DO UPDATE SET requested_at=now(),lease_until=now()+interval '30 minutes',active=true""",(symbol,))
def renew(symbol):
    with connect() as c:
        c.execute("UPDATE subscriptions SET lease_until=now()+interval '30 minutes' WHERE symbol=%s",(symbol,))
if __name__=='__main__':
    from .settings import log_setup
    log_setup()
    refresh(True)
