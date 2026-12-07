"""Read committed append-only Delta files without extra Spark queries."""
import json
import logging
import time
from datetime import timedelta
from urllib.parse import unquote

import pyarrow.parquet as pq
from deltalake import DeltaTable

from ..audit.log import record
from ..bronze.incremental import atomic_json
from ..common.settings import DATA, now
from ..common.db import connect
from . import serving

LOG = logging.getLogger(__name__)


def committed_version(checkpoint, qid, source):
    """Only migrate at a complete Delta version boundary.

    A partial file index cannot safely be converted to a version cursor.
    Refuse rather than duplicate additive SQL bars or silently skip data.
    """
    from ..common.db import query
    commits = [int(p.name) for p in (checkpoint/'commits').glob('*') if p.name.isdigit()]
    if not commits:
        if query('SELECT 1 FROM serving_commits WHERE query_id=%s LIMIT 1',(qid,)):
            raise RuntimeError('Serving SQL commits exist without a complete Spark checkpoint')
        return 0
    bid=max(commits)
    if query('SELECT 1 FROM serving_commits WHERE query_id=%s AND batch_id>%s LIMIT 1',(qid,bid)):
        raise RuntimeError('Unacknowledged Spark serving transaction; run old profile to recover first')
    offset=json.loads((checkpoint/'offsets'/str(bid)).read_text().splitlines()[2])
    # Spark Delta BASE_INDEX is -100 (older versions use -1).
    if offset.get('isStartingVersion') or offset.get('index') not in (-1,-100):
        raise RuntimeError('Serving checkpoint is not at a complete Delta version boundary')
    table=DeltaTable(str(source))
    if offset['reservoirId'] != table.metadata().id:
        raise RuntimeError('Serving checkpoint Delta identity mismatch')
    return int(offset['reservoirVersion'])


def read_commit(source, version):
    file=source/'_delta_log'/f'{version:020d}.json'
    rows=[]
    for line in file.read_text().splitlines():
        action=json.loads(line)
        if action.get('remove',{}).get('dataChange',True) and 'remove' in action:
            raise RuntimeError('Incremental serving requires append-only Delta')
        add=action.get('add')
        if add and add.get('dataChange',True):
            rows.extend(pq.ParquetFile(source/unquote(add['path'])).read().to_pylist())
    return rows


def normalized(row):
    from datetime import datetime, timezone
    return {k:(v.replace(tzinfo=timezone.utc) if isinstance(v,datetime) and v.tzinfo is None else v)
            for k,v in row.items()}


def run_source(kind, source, stop):
    name='serving_'+kind
    state_path=DATA/'checkpoints'/(name+'_python')/'state.json'
    while not (source/'_delta_log').exists():
        if stop.wait(.2): return
    table=DeltaTable(str(source))
    table_id=table.metadata().id
    qid='python-serving-'+kind+'-'+table_id
    if state_path.exists():
        state=json.loads(state_path.read_text())
        if state['table_id']!=table_id:
            raise RuntimeError('Serving Delta identity changed')
        version=state['next_version']
    elif kind=='stock':
        cp=DATA/'checkpoints'/'serving_stock'
        old_qid=serving.lineage('serving_stock')
        version=committed_version(cp,old_qid,source)
    else:
        # Upsert projections can resume at the last fully acknowledged
        # multi-source Spark offset. If a batch was only partially consumed,
        # replay its entire version; primary-key upserts are idempotent.
        cp=DATA/'checkpoints'/'serving_news_gold_v2'
        commits=[int(p.name) for p in (cp/'commits').glob('*') if p.name.isdigit()]
        version=0
        if commits:
            index={'news':0,'gold_stock':1,'gold_join':2}[kind]
            lines=(cp/'offsets'/str(max(commits))).read_text().splitlines()
            raw=lines[2+index]
            if raw!='-':
                offset=json.loads(raw)
                if offset['reservoirId']!=table_id:
                    raise RuntimeError('Combined serving Delta identity mismatch')
                if not offset.get('isStartingVersion'):
                    version=int(offset['reservoirVersion'])
    def persist():
        atomic_json(state_path,dict(table_id=table_id,next_version=version))
    persist()
    LOG.info('PYTHON SERVING %s next Delta version=%d',kind,version)
    next_check=0.0
    while not stop.is_set():
        file=source/'_delta_log'/f'{version:020d}.json'
        if not file.exists():
            if time.monotonic()>=next_check:
                table.update_incremental()
                next_check=time.monotonic()+5
                if table.version()>=version and not file.exists():
                    raise RuntimeError('Required Delta commit unavailable: '+str(file))
            stop.wait(.25)
            continue
        started,timer=now(),time.perf_counter()
        rows=[normalized(row) for row in read_commit(source,version)]
        def write(c):
            if kind=='stock':
                bars=serving.aggregate_stock_bars(rows)
                n=serving.stock(c,bars)
                selected=set(serving.leased_symbols(c))
                quotes,samples=serving.quote_rows_from_records(rows,selected,started-timedelta(minutes=8))
                with c.cursor() as cur:
                    serving.write_latest(cur,quotes)
                    serving.write_samples(cur,samples)
                return n
            if kind=='news':
                eligible=[r for r in rows if r['outcome']=='CANONICAL' and r['reason'] in ('PUBLISHER_VERIFIED','RSS_REPORTED')]
                # news_rows supports dicts for upserts; alerts require attributes.
                from types import SimpleNamespace
                class NewsRow(SimpleNamespace):
                    def asDict(self): return vars(self)
                return serving.news_rows(c,[NewsRow(**r) for r in eligible])
            cols=serving.JOIN if kind=='gold_join' else serving.STOCK
            eligible=[r for r in rows if r['symbol']!='__CLOCK__']
            serving.bulk(c,kind,cols,[serving.tup(r,cols) for r in eligible],('symbol','window_start'))
            return len(eligible)
        result=serving.commit_batch(qid,version,write)
        record(name,qid,version,started,timer,status='SUCCESS' if result is not None else 'REPLAY_COMMITTED',
               input_count=len(rows),output_count=result,writer='python-delta',
               **({'outcome_counts':dict(__import__('collections').Counter(r.get('outcome') for r in rows))} if kind=='news' else {}))
        version+=1
        persist()


def run_recent_quotes(source, stop):
    """Independent, idempotent recent-price projection from committed Silver.
    Never advance or skip the authoritative additive bar-serving cursor.
    Only help when that cursor is behind; historical processing continues.
    """
    from ..common.db import connect
    while not (source/'_delta_log').exists():
        if stop.wait(.5): return
    table=DeltaTable(str(source))
    main_state=DATA/'checkpoints'/'serving_stock_python'/'state.json'
    last=-1
    while not stop.wait(1):
        try:
            table.update_incremental()
            head=table.version()
            if head<=last: continue
            state=json.loads(main_state.read_text()) if main_state.exists() else {}
            if state.get('next_version',0)>=head-1:
                last=head
                continue
            started,perf=now(),time.perf_counter()
            # Only recent commits, not a second replay of all historic bars.
            rows=[]
            for v in range(max(last+1,head-3,0),head+1):
                if (source/'_delta_log'/f'{v:020d}.json').exists():
                    rows.extend(normalized(r) for r in read_commit(source,v))
            with connect() as c:
                selected=set(serving.leased_symbols(c))
                quotes,samples=serving.quote_rows_from_records(rows,selected,started-timedelta(minutes=8))
                if quotes:
                    with c.cursor() as cur:
                        serving.write_latest(cur,quotes)
                        serving.write_samples(cur,samples)
            last=head
            if quotes:
                record('serving_stock_recent','recent-silver-'+table.metadata().id,head,started,perf,
                    input_count=len(rows),output_count=len(quotes),
                    newest_price_age_ms=(now()-max(r[2] for r in quotes)).total_seconds()*1000)
        except Exception:
            LOG.exception('Recent Silver price projection retry; main serving cursor unchanged')
            stop.wait(2)
