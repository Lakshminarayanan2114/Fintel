"""One typed Delta ledger per news stream, preserving all processing outcomes."""
import json,logging,os,re,time,hashlib
from datetime import datetime,timedelta,timezone
from pyspark.sql import functions as F,types as T
from ..common.settings import DATA,MODE,now,parse_time,flag,SILVER_LIMIT_MS
from ..common.spark import ensure,lineage
from ..common.news import clean,source_policy
from ..common.db import query
from ..audit.log import record
from .index import SemanticIndex
from .models import classify,finbert
LOG=logging.getLogger(__name__)
SCHEMA=T.StructType(
    [T.StructField(k,T.StringType()) for k in ('topic','article_id','symbol','headline','text','publisher','url','outcome','canonical_id','content_hash','sentiment','model','reason','query_id')]
    +[T.StructField('partition',T.IntegerType()),T.StructField('offset',T.LongType()),T.StructField('batch_id',T.LongType())]
    +[T.StructField(k,T.TimestampType()) for k in ('published_at','fetched_at','silver_processed_at')]
    +[T.StructField(k,T.DoubleType()) for k in ('positive','negative','neutral','score','similarity')]
    +[T.StructField('embedding',T.ArrayType(T.FloatType())),T.StructField('control',T.BooleanType()),T.StructField('historical',T.BooleanType())])
def relevant(text,aliases):
    lower=text.casefold()
    for alias in aliases:
        alias=alias.casefold().strip()
        short=re.sub(r'\b(limited|ltd|ltd\.)\b','',alias).strip(' .')
        for value in {alias,short}:
            if len(value)>=3 and re.search(r'(?<!\w)'+re.escape(value)+r'(?!\w)',lower): return True
    return False
def aware(t):
    return t.astimezone(timezone.utc)
def start(s):
    path=DATA/'silver'/'news'; ensure(s,path,SCHEMA)
    ix=SemanticIndex(); ix.warm(); exact={}; qid=lineage('silver_news')
    cutoff=now()-timedelta(hours=ix.hours)
    def remember(r):
        if r['outcome']!='CANONICAL': return
        r=dict(r); r['published_at']=aware(r['published_at'])
        exact[(r['symbol'],r['content_hash'])]=r
        ix.add(r)
    history=(s.read.format('delta').load(str(path)).where((F.col('outcome')=='CANONICAL')&(F.col('published_at')>=F.lit(cutoff)))
             .orderBy(F.desc('published_at')).limit(ix.limit).collect())
    for r in reversed(history): remember(r.asDict())
    # Recover the committed high-water batch from the authoritative Delta ledger once.
    # One writer per checkpoint; txnAppId/txnVersion still protects Delta writes.
    committed=s.read.format('delta').load(str(path)).where(F.col('query_id')==qid).agg(F.max('batch_id').alias('max_batch')).first().max_batch
    last_committed=-1 if committed is None else int(committed)
    aliases={}; last_alias=0; last_prune=0
    if flag('FINBERT_PANDAS_UDF',True):
        # Warm an executor Python worker; runtime worker reuse is best-effort.
        s.createDataFrame([('Financial market warmup',)],['text']).select(classify('text')).collect()
    else: finbert(['Financial market warmup'])
    def process(batch,bid):
        nonlocal aliases,last_alias,last_prune,last_committed
        started=now(); perf=time.perf_counter(); counts=dict(exact_duplicates=0,semantic_duplicates=0,rejected_count=0)
        result=[]; candidates=[]; pending_hash={}; minilm_ms=0.; search_ms=0.; finbert_ms=0.
        try:
            if bid<=last_committed:
                record('silver_news',qid,bid,started,perf,status='REPLAY_COMMITTED')
                return
            if time.monotonic()-last_alias>60 or not aliases:
                aliases={r['symbol']:r['aliases'] for r in query('SELECT symbol,aliases FROM securities WHERE listed')}
                last_alias=time.monotonic()
            if ix.disabled.exists(): ix.enabled=False
            if time.monotonic()-last_prune>300:
                if ix.enabled: ix.prune()
                cutoff=now()-timedelta(hours=ix.hours)
                for k in list(exact):
                    if exact[k]['published_at']<cutoff: del exact[k]
                last_prune=time.monotonic()
            rows=batch.select('topic','partition','offset','raw_payload').collect()
            for raw in rows:
                r=dict(topic=raw.topic,partition=raw.partition,offset=raw.offset,query_id=qid,batch_id=bid,control=False,historical=False)
                try:
                    d=json.loads(raw.raw_payload)
                    r.update(article_id=d.get('article_id'),symbol=d.get('symbol'),headline=clean(d.get('headline')),publisher=d.get('publisher'),url=d.get('url'))
                    r['published_at']=parse_time(d['published_at']); r['fetched_at']=parse_time(d['fetched_at'])
                    if d.get('control'):
                        r.update(control=True,outcome='CLOCK'); result.append(r); continue
                    if not r['article_id'] or not r['headline'] or not r['url']: raise ValueError('missing article fields')
                    if r['published_at']>r['fetched_at']+timedelta(minutes=1): raise ValueError('future publication')
                    if source_policy(d.get('publisher_url',''),r['url'],r['publisher'] or '')!='trusted': raise ValueError('blocked or unverified publisher')
                    r['text']=(r['headline']+' '+clean(d.get('raw_text'))).strip()
                    if not relevant(r['text'],aliases.get(r['symbol'],[])): raise ValueError('company relevance unverified')
                    r['historical']=(r['fetched_at']-r['published_at']).total_seconds()>600
                    r['content_hash']=hashlib.sha256(r['text'].casefold().encode()).hexdigest()
                    key=(r['symbol'],r['content_hash'])
                    old=exact.get(key) or pending_hash.get(key)
                    if old:
                        r.update(outcome='EXACT_DUPLICATE',canonical_id=old.get('canonical_id') or old['article_id'],similarity=1.)
                        counts['exact_duplicates']+=1; result.append(r); continue
                    pending_hash[key]=r; candidates.append(r)
                except (ValueError,KeyError,TypeError,AttributeError) as exc:
                    r.update(outcome='REJECTED',reason=str(exc)[:250]); counts['rejected_count']+=1; result.append(r)
            vectors=None
            if ix.enabled and candidates:
                try:
                    t=time.perf_counter(); vectors=ix.embed([r['text'] for r in candidates]); minilm_ms=(time.perf_counter()-t)*1000
                    if minilm_ms>ix.budget:
                        ix.disable('MiniLM exceeded semantic budget %.1fms'%minilm_ms)
                        vectors=None
                except Exception as exc:
                    ix.disable('embedding error '+type(exc).__name__)
            unique=[]; provisional=[]
            for i,r in enumerate(candidates):
                old=None; score=0.
                if ix.enabled and vectors is not None:
                    t=time.perf_counter()
                    old,score=ix.match(r['symbol'],vectors[i],r['text'],r['published_at'])
                    # Same-batch candidates, not committed to the persistent index yet.
                    if old is None:
                        from .index import financial_signature
                        for earlier in provisional:
                            if earlier['symbol']!=r['symbol'] or financial_signature(earlier['text'])!=financial_signature(r['text']): continue
                            import numpy as np
                            sim=float(np.asarray(earlier['embedding'],dtype='float32')@vectors[i])
                            if sim>=ix.threshold and abs((r['published_at']-earlier['published_at']).total_seconds())<=ix.hours*3600:
                                old=earlier; score=sim; break
                    search_ms+=(time.perf_counter()-t)*1000
                    if minilm_ms+search_ms>ix.budget:
                        ix.disable('semantic budget exceeded'); old=None
                    else: r['embedding']=vectors[i].tolist()
                if old:
                    r.update(outcome='SEMANTIC_DUPLICATE',canonical_id=old['article_id'],similarity=score); counts['semantic_duplicates']+=1
                    result.append(r)
                else:
                    r.update(outcome='CANONICAL',canonical_id=r['article_id'],model=os.getenv('FINBERT_PATH','ProsusAI/finbert'))
                    unique.append(r)
                    if r.get('embedding') is not None: provisional.append(r)
            # Resolve exact duplicates of a candidate which itself became a semantic duplicate.
            redirects={r['article_id']:r['canonical_id'] for r in result if r['outcome']=='SEMANTIC_DUPLICATE'}
            for r in result:
                if r['outcome']=='EXACT_DUPLICATE': r['canonical_id']=redirects.get(r['canonical_id'],r['canonical_id'])
            if unique:
                t=time.perf_counter()
                texts=[r['text'] for r in unique]
                if flag('FINBERT_PANDAS_UDF',True):
                    scores=s.createDataFrame(list(enumerate(texts)),['i','text']).coalesce(1).select('i',classify('text').alias('p')).collect()
                    predictions={x.i:x.p.asDict() for x in scores}
                else: predictions=dict(enumerate(finbert(texts)))
                for i,r in enumerate(unique): r.update(predictions[i])
                finbert_ms=(time.perf_counter()-t)*1000
                result.extend(unique)
            finished=now()
            for r in result: r['silver_processed_at']=finished
            if result:
                (s.createDataFrame(result,SCHEMA).coalesce(1).write.format('delta').mode('append')
                    .option('txnAppId',qid).option('txnVersion',bid).save(str(path)))
                last_committed=bid
            for r in unique: remember(r)
            elapsed=(time.perf_counter()-perf)*1000
            if any(not r.get('control') for r in result) and elapsed>=SILVER_LIMIT_MS: ix.disable('full Silver batch exceeded 2000ms: %.1fms'%elapsed)
            record('silver_news',qid,bid,started,perf,input_count=len(rows),output_count=len(result),canonical=len(unique),
                minilm_ms=round(minilm_ms,1),cosine_ms=round(search_ms,1),finbert_ms=round(finbert_ms,1),
                semantic_enabled=ix.enabled,spec_limit_ms=SILVER_LIMIT_MS,within_spec=elapsed<SILVER_LIMIT_MS,**counts)
        except Exception as exc:
            record('silver_news',qid,bid,started,perf,status='FAILED',error=type(exc).__name__)
            raise
    return (s.readStream.format('delta').option('maxFilesPerTrigger',int(os.getenv('NEWS_MAX_FILES','4'))).load(str(DATA/'bronze'/'news'))
        .writeStream.queryName('silver_news').foreachBatch(process).outputMode('append')
        .option('checkpointLocation',str(DATA/'checkpoints'/'silver_news'))
        .trigger(processingTime=os.getenv('TRIGGER_SECONDS','1')+' seconds').start())
