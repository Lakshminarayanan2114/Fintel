"""Share durable news decisions between search serving and the Bronze replay."""
import hashlib
import os
from datetime import timedelta

from psycopg.types.json import Jsonb

from ..common.db import connect
from ..common.news import clean, discovery_status
from ..common.settings import parse_time
from .index import SemanticIndex
from .models import finbert

PREDICTION = ('sentiment', 'positive', 'negative', 'neutral', 'score')


def validate(event, aliases):
    row = {key: event.get(key) for key in ('article_id', 'symbol', 'publisher', 'url')}
    row['headline'] = clean(event.get('headline'))
    for key in ('published_at', 'fetched_at'):
        row[key] = parse_time(event[key])
    if row['published_at'] > row['fetched_at'] + timedelta(minutes=1):
        raise ValueError('future publication')
    if event.get('control'):
        return dict(row, control=True, outcome='CLOCK')
    if not all(row.get(key) for key in ('article_id', 'symbol', 'headline', 'url')):
        raise ValueError('missing article fields')
    policy = discovery_status(event, aliases)
    if policy != 'TRUSTED_PENDING':
        raise ValueError('unverified publisher' if policy else 'invalid, blocked or irrelevant article')
    row['text'] = (row['headline'] + ' ' + clean(event.get('raw_text'))).strip()
    row['historical'] = row['fetched_at'] - row['published_at'] > timedelta(minutes=10)
    row['content_hash'] = hashlib.sha256(row['text'].casefold().encode()).hexdigest()
    return row


class Decisions:
    def __init__(self):
        self.index = SemanticIndex()
        self.index.warm()
        finbert(['Financial market warmup'])

    def seed(self, rows):
        with connect() as c:
            for row in rows:
                canonical = row['outcome'] == 'CANONICAL'
                self.insert(c, row, row['canonical_id'] or row['article_id'], canonical)

    @staticmethod
    def insert(c, row, canonical_id, canonical):
        prediction = {key: row[key] for key in PREDICTION} if canonical else None
        c.execute("""INSERT INTO news_decisions
            (symbol,content_hash,article_id,canonical_id,published_at,fetched_at,text,embedding,prediction,model)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
            (row['symbol'], row['content_hash'], row['article_id'], canonical_id,
             row['published_at'], row['fetched_at'], row['text'], row.get('embedding'),
             Jsonb(prediction) if prediction else None, row.get('model')))

    def resolve(self, c, symbol, rows):
        if not rows:
            return []
        c.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))', ('fintel-news:' + symbol,))
        decisions = {r['content_hash']: r for r in c.execute(
            'SELECT * FROM news_decisions WHERE symbol=%s AND content_hash=ANY(%s)',
            (symbol, list({r['content_hash'] for r in rows})))}
        fresh = {}
        for row in rows:
            if row['content_hash'] not in decisions:
                fresh.setdefault(row['content_hash'], row)

        if fresh:
            self.classify_new(c, symbol, list(fresh.values()))
            decisions.update({r['content_hash']: r for r in c.execute(
                'SELECT * FROM news_decisions WHERE symbol=%s AND content_hash=ANY(%s)', (symbol, list(fresh)))})

        result = []
        for row in rows:
            decision = decisions[row['content_hash']]
            same_delivery = (row['article_id'], row['fetched_at']) == (decision['article_id'], decision['fetched_at'])
            source = [str(row[k]) for k in ('topic', 'partition', 'offset')] if 'topic' in row else None
            if same_delivery and source and decision['source'] is None:
                c.execute('UPDATE news_decisions SET source=%s WHERE symbol=%s AND content_hash=%s',
                          (source, symbol, row['content_hash']))
                decision['source'] = source
            owns = same_delivery and (source is None or source == decision['source'])
            row['canonical_id'] = decision['canonical_id']
            if owns and decision['prediction'] is not None:
                row.update(decision['prediction'], outcome='CANONICAL',
                           embedding=decision['embedding'], model=decision['model'])
            elif owns:
                row.update(outcome='SEMANTIC_DUPLICATE')
            else:
                row.update(outcome='EXACT_DUPLICATE', similarity=1.)
            result.append(row)
        return result

    def classify_new(self, c, symbol, rows):
        canonical = []
        duplicates = []
        vectors = self.index.embed([r['text'] for r in rows])
        if vectors is not None:
            start = min(r['published_at'] for r in rows)
            end = max(r['published_at'] for r in rows)
            history = c.execute("""SELECT article_id,symbol,published_at,text,embedding FROM news_decisions
                WHERE symbol=%s AND prediction IS NOT NULL AND embedding IS NOT NULL
                AND published_at BETWEEN %s AND %s ORDER BY published_at DESC LIMIT %s""",
                (symbol, start - timedelta(hours=self.index.hours),
                 end + timedelta(hours=self.index.hours), self.index.limit))
            # Each transaction uses a private index snapshot, including earlier rows in this batch.
            index = SemanticIndex()
            index.enabled = True
            index.rows[symbol] = list(history)
            index.rebuild(symbol)
            for row, vector in zip(rows, vectors):
                match, _ = index.match(symbol, vector, row['text'], row['published_at'])
                if match:
                    duplicates.append((row, match['article_id']))
                else:
                    row['embedding'] = vector.tolist()
                    index.add(row)
                    canonical.append(row)
        else:
            canonical = rows
        if canonical:
            for row, prediction in zip(canonical, finbert([r['text'] for r in canonical])):
                row.update(prediction, model=os.getenv('FINBERT_PATH', 'ProsusAI/finbert'))
                self.insert(c, row, row['article_id'], True)
        for row, canonical_id in duplicates:
            self.insert(c, row, canonical_id, False)
