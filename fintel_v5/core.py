import hashlib, json, math
from datetime import timedelta
from .settings import parse_time, session_open
from .companies import COMPANIES

def stable_id(*parts):
    return hashlib.sha256(json.dumps(parts,ensure_ascii=False,separators=(',',':')).encode()).hexdigest()

def stock_event(symbol, timestamp, price, source, origin, fetched_at, resolution='1m'):
    t=parse_time(timestamp)
    f=parse_time(fetched_at)
    price=float(price)
    if symbol not in COMPANIES or not math.isfinite(price) or price<=0:
        raise ValueError('Invalid stock')
    if origin not in ('history','live') or t>f+timedelta(minutes=2):
        raise ValueError('Invalid origin or future market timestamp')
    return dict(kind='stock',event_id=stable_id(symbol,t.isoformat(),source,resolution),symbol=symbol,event_time=t.isoformat(),price=price,source=source,origin=origin,fetched_at=f.isoformat(),resolution=resolution)

def validate_stock(d):
    x=stock_event(d['symbol'],d['event_time'],d['price'],d['source'],d['origin'],d['fetched_at'],d['resolution'])
    if d['event_id']!=x['event_id']:
        raise ValueError('Invalid stock identity')
    return x

def freshness(published, available, current, max_minutes=15):
    p,a,c=map(parse_time,(published,available,current))
    if a>c or p>c: return 'unavailable'
    if p.date()==c.date() and session_open(p) and session_open(c) and c-p<=timedelta(minutes=max_minutes): return 'fresh'
    if p.date()==c.date(): return 'intraday / premarket'
    return 'historical'

def marker_price(prices, event, tolerance_seconds=120):
    t=parse_time(event)
    if not session_open(t): return None
    candidates=[]
    for ts,price in prices:
        p=parse_time(ts)
        if p.date()==t.date() and 0<=(t-p).total_seconds()<=tolerance_seconds:
            candidates.append((p,price))
    return max(candidates,key=lambda x:x[0])[1] if candidates else None
