import calendar, re, html, hashlib
from urllib.parse import urlencode,urlparse
from datetime import datetime,timezone,timedelta
import requests,feedparser
from .settings import now
from .providers import stable
BLOCKED=('facebook.com','instagram.com','tiktok.com','reddit.com','quora.com','x.com','twitter.com','youtube.com','threads.net','telegram.me','t.me')
TRUSTED=('reuters.com','bloomberg.com','moneycontrol.com','economictimes.indiatimes.com','business-standard.com','cnbctv18.com','livemint.com','thehindubusinessline.com','nseindia.com','sebi.gov.in','financialexpress.com','ndtvprofit.com','newsable.asianetnews.com','indiashippingnews.com','psuwatch.com','lokmattimes.com','timesofindia.indiatimes.com','timesofindia.com','ndtv.com','thehindu.com','indianexpress.com','hindustantimes.com','businessinsider.in','businessupturn.com','bseindia.com','businessworld.in','theprint.in','fortuneindia.com','outlookbusiness.com')
def matches_domain(host,domains):
    return any(host==d or host.endswith('.'+d) for d in domains)
def host(url):
    return (urlparse(str(url)).hostname or '').lower().rstrip('.')
def source_policy(source_url,article_url,publisher):
    hosts=(host(source_url),host(article_url))
    if any(matches_domain(h,BLOCKED) for h in hosts): return 'blocked'
    if re.search(r'\b(facebook|instagram|reddit|quora|tiktok|twitter|youtube)\b',publisher,re.I): return 'blocked'
    if any(matches_domain(h,TRUSTED) for h in hosts): return 'trusted'
    return 'unverified'
def clean(text):
    return ' '.join(html.unescape(re.sub(r'<[^>]*>',' ',str(text or ''))).split())
def search_phrase(name,symbol):
    # Exchange legal names can be too restrictive in quoted RSS searches.
    short=re.sub(r'\s+(?:limited|ltd\.?)\s*
    r=requests.get(url,headers={'User-Agent':'Mozilla/5.0'},timeout=(2,5))
    r.raise_for_status()
    f=feedparser.parse(r.content)
    if f.bozo and not f.entries: raise ValueError('RSS parse failed')
    stamp=now(); out=[]
    for e in f.entries:
        src=e.get('source',{})
        pub=e.get('published_parsed')
        link=e.get('link','')
        # Preserve source text as received; validation occurs in Silver.
        published=datetime.fromtimestamp(calendar.timegm(pub),timezone.utc).isoformat() if pub else None
        out.append(dict(kind='news',article_id=stable(e.get('id') or link or e.get('title','')),
            symbol=row['symbol'],headline=e.get('title',''),raw_text=e.get('summary',''),url=link,
            publisher=src.get('title',''),publisher_url=src.get('href',''),published_at=published,
            fetched_at=stamp.isoformat(),raw_entry=dict(e),control=False))
    return out

def relevant(text,aliases):
    lower=text.casefold()
    for alias in aliases:
        alias=alias.casefold().strip()
        short=re.sub(r'\b(limited|ltd|ltd\.)\b','',alias).strip(' .')
        for value in {alias,short}:
            if len(value)>=3 and re.search(r'(?<!\w)'+re.escape(value)+r'(?!\w)',lower): return True
    return False
,'',name,flags=re.I).strip()
    return '"'+short+'" when:7d' if short else '"'+symbol+'" when:7d'
def fetch(row):
    url='https://news.google.com/rss/search?'+urlencode({'q':search_phrase(row['name'],row['symbol']),'hl':'en-IN','gl':'IN','ceid':'IN:en'})
    r=requests.get(url,headers={'User-Agent':'Mozilla/5.0'},timeout=(2,5))
    r.raise_for_status()
    f=feedparser.parse(r.content)
    if f.bozo and not f.entries: raise ValueError('RSS parse failed')
    stamp=now(); out=[]
    for e in f.entries:
        src=e.get('source',{})
        pub=e.get('published_parsed')
        link=e.get('link','')
        # Preserve source text as received; validation occurs in Silver.
        published=datetime.fromtimestamp(calendar.timegm(pub),timezone.utc).isoformat() if pub else None
        out.append(dict(kind='news',article_id=stable(e.get('id') or link or e.get('title','')),
            symbol=row['symbol'],headline=e.get('title',''),raw_text=e.get('summary',''),url=link,
            publisher=src.get('title',''),publisher_url=src.get('href',''),published_at=published,
            fetched_at=stamp.isoformat(),raw_entry=dict(e),control=False))
    return out

def relevant(text,aliases):
    lower=text.casefold()
    for alias in aliases:
        alias=alias.casefold().strip()
        short=re.sub(r'\b(limited|ltd|ltd\.)\b','',alias).strip(' .')
        for value in {alias,short}:
            if len(value)>=3 and re.search(r'(?<!\w)'+re.escape(value)+r'(?!\w)',lower): return True
    return False

# Discovery remains separate from approved, classified Silver news.
def discovery_status(event,aliases):
    if event.get('control'): return None
    try:
        from .settings import parse_time
        url=urlparse(str(event.get('url') or ''))
        if url.scheme not in ('https','http') or not url.hostname or not clean(event.get('headline')): return None
        if parse_time(event['published_at'])>parse_time(event['fetched_at'])+timedelta(minutes=1): return None
        policy=source_policy(event.get('publisher_url',''),event.get('url',''),event.get('publisher') or '')
        if policy=='blocked': return None
        if re.search(r'\bshare price\s*[-–—]\s*(?:upstox|groww|moneycontrol)\s*
        if not relevant(clean(event.get('headline'))+' '+clean(event.get('raw_text')),aliases): return None
        return 'TRUSTED_PENDING' if policy=='trusted' else 'UNVERIFIED_SOURCE'
    except (ValueError,TypeError,KeyError,AttributeError): return None
,clean(event.get('headline')),re.I): return None
        if not relevant(clean(event.get('headline'))+' '+clean(event.get('raw_text')),aliases): return None
        return 'TRUSTED_PENDING' if policy=='trusted' else 'UNVERIFIED_SOURCE'
    except (ValueError,TypeError,KeyError,AttributeError): return None
