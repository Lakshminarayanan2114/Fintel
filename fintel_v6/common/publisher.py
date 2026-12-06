"""Publisher verification for the news producer. Spark consumes its evidence."""
import ipaddress
import json
import os
import re
import socket
import time
from datetime import datetime, timedelta
from html.parser import HTMLParser
from urllib.parse import urljoin, urlsplit
from urllib.robotparser import RobotFileParser
from zoneinfo import ZoneInfo

import requests
from functools import lru_cache

from .news import BLOCKED, TRUSTED, host, matches_domain, relevant, clean
from .settings import IST, now, parse_time

DEFAULT_INDIAN = {'marketsmojo.com', 'kalkinemedia.com', 'kalkine.co.in'}
ARTICLE_TYPES = {'Article', 'NewsArticle', 'BlogPosting', 'LiveBlogPosting', 'Report', 'AnalysisNewsArticle', 'OpinionNewsArticle', 'ReportageNewsArticle'}


@lru_cache(maxsize=8)
def policy(config):
    extra = json.loads(config)
    if not isinstance(extra, dict):
        raise ValueError('NEWS_PUBLISHER_POLICY must map reviewed domains to time zones')
    for domain, zone in extra.items():
        if not re.fullmatch(r'(?:[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\.)+[a-z]{2,}', domain) or matches_domain(domain, BLOCKED):
            raise ValueError('Invalid publisher policy domain')
        if zone is not None:
            ZoneInfo(zone)
    return dict.fromkeys(TRUSTED) | dict.fromkeys(DEFAULT_INDIAN, 'Asia/Kolkata') | extra


def approved(url):
    domain = host(url)
    entries = policy(os.getenv('NEWS_PUBLISHER_POLICY', '{}'))
    matches = [entry for entry in entries if matches_domain(domain, (entry,))]
    return (domain, entries[max(matches, key=len)]) if matches and not matches_domain(domain, BLOCKED) else None


@lru_cache(maxsize=512)
def public_host(domain, cache_period):
    return all(ipaddress.ip_address(item[4][0]).is_global
               for item in socket.getaddrinfo(domain, 443, type=socket.SOCK_STREAM))


@lru_cache(maxsize=512)
def robots(domain, cache_period):
    agent = 'FinTel'
    response = requests.get(f'https://{domain}/robots.txt', allow_redirects=False,
                            timeout=(1, 1), headers={'User-Agent': agent}, stream=True)
    with response:
        if response.status_code in (404, 410):
            return None
        if response.status_code != 200:
            raise ValueError('publisher robots policy unavailable')
        parser = RobotFileParser()
        parser.parse(response.raw.read(65536).decode('utf-8', errors='replace').splitlines())
        return parser


def fetch_document(url, feed=False):
    deadline = time.monotonic() + 5
    with requests.Session() as session:
        for _ in range(4):
            parsed = urlsplit(url)
            if (parsed.scheme != 'https' or parsed.username or parsed.password or parsed.port not in (None, 443)
                    or not (approved(url) or (parsed.hostname == 'news.google.com' and parsed.path.startswith(('/rss/articles/', '/articles/'))))
                    or not public_host(parsed.hostname, int(time.monotonic()//60))):
                raise ValueError('publisher URL outside policy')
            if approved(url):
                rules = robots(parsed.hostname, int(time.monotonic()//300))
                if rules and not rules.can_fetch('FinTel', url):
                    raise ValueError('publisher robots policy disallows access')
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError('publisher deadline')
            with session.get(url, allow_redirects=False, stream=True, timeout=(min(1.25, remaining), min(1.75, remaining)),
                             headers={'User-Agent': 'FinTel'}) as response:
                if response.is_redirect:
                    url = urljoin(url, response.headers['Location'])
                    continue
                response.raise_for_status()
                content_type = response.headers.get('Content-Type', '').lower()
                if feed and not approved(url):
                    raise ValueError('feed redirect outside publisher policy')
                if not feed and 'html' not in content_type:
                    raise ValueError('original publisher page unavailable')
                chunks = bytearray()
                for chunk in response.iter_content(16384):
                    chunks.extend(chunk)
                    if time.monotonic() > deadline:
                        raise TimeoutError('publisher deadline')
                    if len(chunks) >= 524288:
                        break
                html = chunks.decode(response.encoding or 'utf-8', errors='replace')
                if approved(url):
                    return url, html
                metadata = Metadata()
                metadata.feed(html)
                target = metadata.canonical or metadata.meta.get('og:url')
                if not target or not approved(urljoin(url,target)):
                    raise ValueError('Google News link has no public publisher target')
                url = urljoin(url,target)
    raise ValueError('publisher redirect limit')


def fetch_page(url):
    return fetch_document(url)


class Metadata(HTMLParser):
    def __init__(self):
        super().__init__()
        self.meta = {}
        self.json_blocks = []
        self.script = None
        self.times = []
        self.visible = None
        self.canonical = None

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if tag == 'link' and (a.get('rel') or '').lower() == 'canonical':
            self.canonical = a.get('href')
        elif tag == 'meta':
            key = (a.get('property') or a.get('name') or a.get('itemprop') or '').lower()
            if key and a.get('content'):
                self.meta.setdefault(key, a['content'])
        elif tag == 'script' and a.get('type') == 'application/ld+json':
            self.script = []
        elif tag == 'time':
            marker = ' '.join(a.get(k) or '' for k in ('itemprop', 'class', 'aria-label')).lower()
            self.visible = [marker, a.get('datetime'), []]

    def handle_data(self, data):
        if self.script is not None:
            self.script.append(data)
        if self.visible is not None:
            self.visible[2].append(data)
        elif self.script is None and (match := re.fullmatch(
                r'\s*Published(?: on)?\s*:?\s+((?:\d{4}-\d{2}-\d{2}|[A-Za-z]+ \d{1,2}, \d{4}|\d{1,2} [A-Za-z]+ \d{4}).*?)\s*',data,re.I)):
            self.times.append(match[1])

    def handle_endtag(self, tag):
        if tag == 'script' and self.script is not None:
            self.json_blocks.append(''.join(self.script))
            self.script = None
        elif tag == 'time' and self.visible is not None:
            marker, value, parts = self.visible
            text = ' '.join(parts).strip()
            if re.search(r'\b(?:publish(?:ed)?|datepublished)\b', marker+' '+text, re.I):
                self.times.append(value or re.sub(r'^Published(?: on)?\s*:?\s*', '', text, flags=re.I))
            self.visible = None


def nodes(value):
    if isinstance(value, list):
        for item in value:
            yield from nodes(item)
    elif isinstance(value, dict):
        yield value
        yield from nodes(value.get('@graph', []))
        yield from nodes(value.get('mainEntity', []))


def publication_time(value, zone):
    if not isinstance(value, str) or not value.strip():
        return None
    value = value.strip()
    try:
        return parse_time(value)
    except ValueError:
        if not zone:
            return None
    try:
        local = datetime.fromisoformat(value)
    except ValueError:
        for fmt in ('%B %d, %Y %I:%M %p IST', '%B %d, %Y', '%d %B %Y'):
            try:
                local = datetime.strptime(value, fmt)
                break
            except ValueError:
                continue
        else:
            return None
    return local.replace(tzinfo=ZoneInfo(zone))


def extract(html, zone, aliases):
    parser = Metadata()
    parser.feed(html)
    found = []
    decoder = json.JSONDecoder()
    for block in parser.json_blocks:
        # Some publishers place consecutive JSON-LD objects in one script.
        rest = block.lstrip()
        for _ in range(32):
            if not rest:
                break
            try:
                value, end = decoder.raw_decode(rest)
                found.extend(nodes(value))
            except (ValueError, RecursionError):
                break
            rest = rest[end:].lstrip()
    relevant_articles = []
    for item in found:
        types = item.get('@type', [])
        types = [types] if isinstance(types, str) else types if isinstance(types, list) else []
        if ARTICLE_TYPES.intersection(t.rsplit('/', 1)[-1] for t in types if isinstance(t, str)):
            if relevant(clean(item.get('headline')), aliases):
                relevant_articles.append(item)
    item = relevant_articles[0] if relevant_articles else {}
    title = clean(item.get('headline') or parser.meta.get('og:title'))
    if not title or not relevant(title, aliases):
        raise ValueError('publisher headline does not identify the company')
    if multiple_dates := {publication_time(article.get('datePublished'), zone) for article in relevant_articles} - {None}:
        if len(multiple_dates) > 1:
            raise ValueError('ambiguous publisher article')
    dates = [date for value in (item.get('datePublished'), parser.meta.get('article:published_time'),
                                parser.meta.get('datepublished'), *parser.times)
             if (date := publication_time(value, zone)) is not None]
    if len({date.astimezone(IST).date() for date in dates}) > 1:
        raise ValueError('conflicting publisher publication dates')
    published = dates[0] if dates else None
    modified = publication_time(item.get('dateModified') or parser.meta.get('article:modified_time')
                                or parser.meta.get('datemodified'), zone)
    return title, published, modified


def category(text):
    if re.search(r'\b(?:target price|price target|buy rating|sell rating|hold rating|outperform|underperform|reiterates buy|maintains buy|buy call|sell call)\b', text, re.I):
        return 'Stock recommendation'
    if re.search(r'\b(?:quarterly results|quarterly profit|net profit|earnings results|Q[1-4] results)\b', text, re.I):
        return 'Financial results'
    if re.search(r'\b(?:analysts?|brokerage|outlook|forecast|estimates)\b', text, re.I):
        return 'Analyst opinion'
    if re.search(r'\b(?:share price|stock price|shares rise|shares fall|shares slip|shares gain)\b', text, re.I):
        return 'Price commentary'
    if re.search(r'\b(?:open(?:s|ed|ing)?|announc\w+|appoint\w+|acqui\w+|launch\w+|expan\w+|dividend|merger|filing|stores?|contract|order win)\b', text, re.I):
        return 'Corporate development'
    return 'Other news'


def recent_limit(at):
    local = at.astimezone(IST)
    holidays = {value.strip() for value in os.getenv('NSE_HOLIDAYS', '').split(',')}
    closed = lambda day: day.weekday() >= 5 or day.isoformat() in holidays
    return 72 if closed(local.date()) or closed(local.date()-timedelta(days=1)) else 24


@lru_cache(maxsize=1024)
def page_evidence(url, aliases, cache_period):
    return read_evidence(url, aliases, fetch_page)


def read_evidence(url, aliases, load):
    original, html = load(url)
    match = approved(original)
    if match is None:
        raise ValueError('publisher approval required')
    return (original, *extract(html, match[1], aliases))


def verify(event, aliases, load=None):
    url = event.get('original_url') or event['url']
    evidence = (page_evidence(url, tuple(aliases), int(time.monotonic()//180)) if load is None else read_evidence(url, aliases, load))
    original, title, published, modified = evidence
    verified = now()
    if published is None or published > verified:
        raise ValueError('publisher publication date missing or in the future')
    return dict(event, headline=title, publisher=host(original), original_url=original,
                publisher_published_at=published.isoformat(),
                publisher_modified_at=modified.isoformat() if modified else None, verified_at=verified.isoformat(),
                news_category=category(title), delivery_variant='publisher_verified')
