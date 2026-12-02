import math
from urllib.parse import urlparse
from .companies import COMPANIES
from .core import stable_id, validate_stock
from .settings import parse_time

def validate_news(d):
    if d.get('kind')!='news': raise ValueError('Wrong event kind')
    pub,fetched=map(parse_time,(d['published_at'],d['fetched_at']))
    if pub>fetched: raise ValueError('Publication after fetch')
    url=d['url']
    if urlparse(url).scheme not in ('http','https'): raise ValueError('Invalid article URL')
    if d['article_id']!=stable_id('rss',url): raise ValueError('Invalid article identity')
    if not isinstance(d['symbols'],list): raise ValueError('Invalid symbols')
    symbols=sorted(set(d['symbols']))
    if not symbols or any(s not in COMPANIES for s in symbols): raise ValueError('Invalid companies')
    if not isinstance(d['headline'],str) or not d['headline'].strip(): raise ValueError('Missing headline')
    return dict(kind='news',article_id=d['article_id'],headline=d['headline'][:2000],description=str(d.get('description',''))[:12000],url=url,source=str(d.get('source',''))[:500],published_at=pub.isoformat(),fetched_at=fetched.isoformat(),symbols=symbols,category=str(d.get('category',''))[:500])

def validate(kind,d):
    if d.get('kind')!=kind: raise ValueError('Wrong event kind')
    return validate_stock(d) if kind=='stock' else validate_news(d)
