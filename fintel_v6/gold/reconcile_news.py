"""Repair missing PostgreSQL news projections using committed canonical Silver.
Dry-run by default. No Delta/checkpoint edits and no synthetic sentiment.
"""
import argparse
from collections import Counter
from datetime import datetime,timedelta,timezone
from types import SimpleNamespace
import pyarrow as pa
import pyarrow.dataset as ds
from deltalake import DeltaTable
from ..common.settings import DATA,now,SCHEMA,log_setup
from ..common.db import connect
from ..common.publisher import category
from ..silver.news_decisions import persist_publication
from .serving import news_rows

def normalize(row):
    return {k:(v.replace(tzinfo=timezone.utc) if isinstance(v,datetime) and v.tzinfo is None else v) for k,v in row.items()}

class NewsRow(SimpleNamespace):
    def asDict(self): return vars(self)

def reconcile(days=7,apply=False):
    source=DATA/'silver'/'news'
    dataset=DeltaTable(str(source)).to_pyarrow_dataset()
    typ=dataset.schema.field('published_at').type
    cutoff=now()-timedelta(days=days)
    if pa.types.is_timestamp(typ) and typ.tz is None:cutoff=cutoff.replace(tzinfo=None)
    filt=(ds.field('outcome')=='CANONICAL') & ds.field('reason').isin(['RSS_REPORTED','PUBLISHER_VERIFIED']) & (ds.field('published_at')>=pa.scalar(cutoff,type=typ))
    columns=['article_id','symbol','headline','publisher','url','published_at','fetched_at',
             'sentiment','positive','negative','neutral','score','model','reason','historical']
    counts=Counter()
    for batch in dataset.scanner(columns=columns,filter=filt,batch_size=256).to_batches():
        with connect() as c:
            for original in batch.to_pylist():
                row=normalize(original);counts['canonical_seen']+=1
                if not all(row.get(k) is not None for k in ('article_id','symbol','headline','url','published_at','fetched_at','sentiment','score','model','positive','negative','neutral')):
                    counts['incomplete_prediction']+=1;continue
                key=(row['symbol'],row['article_id'])
                existing=c.execute('SELECT silver_projected_at FROM classified_news WHERE symbol=%s AND article_id=%s',key).fetchone()
                if existing and existing['silver_projected_at'] is not None:
                    counts['already_projected']+=1;continue
                evidence=c.execute('SELECT * FROM news_publications WHERE symbol=%s AND article_id=%s',key).fetchone()
                if evidence:
                    published=evidence['publisher_published_at'] or evidence['rss_published_at']
                    if published!=row['published_at']:
                        counts['timestamp_conflict']+=1;continue
                elif row['reason']=='RSS_REPORTED':
                    # These original timestamps are retained in validated Silver.
                    # Do not reconstruct missing publisher verification evidence.
                    if row['published_at']>row['fetched_at']:
                        counts['invalid_chronology']+=1;continue
                    if apply:
                        persist_publication(c,dict(row,rss_published_at=row['published_at'],
                            discovered_at=row['fetched_at'],publisher_modified_at=None,category=category(row['headline'])))
                else:
                    counts['missing_publisher_evidence']+=1;continue
                counts['recoverable']+=1
                if apply:
                    news_rows(c,[NewsRow(**row)],alert=False)
                    c.execute('INSERT INTO news_silver_commits(symbol,article_id) VALUES(%s,%s) ON CONFLICT DO NOTHING',key)
                    counts['projected']+=1
    return dict(counts)

def main():
    p=argparse.ArgumentParser();p.add_argument('--days',type=int,default=7);p.add_argument('--apply',action='store_true');a=p.parse_args()
    if not 1<=a.days<=30:p.error('days must be 1 to 30')
    log_setup()
    print('SCHEMA:',SCHEMA,'DATA:',DATA,'APPLY:',a.apply)
    print(reconcile(a.days,a.apply))
if __name__=='__main__':main()
