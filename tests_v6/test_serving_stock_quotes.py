import json
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import pyarrow.parquet as parquet

from fintel_v6.gold.serving import stock_quote_rows


def test_chart_samples_only_committed_silver_and_preserve_latest_tick(tmp_path):
    start=datetime(2026,12,6,12,tzinfo=timezone.utc)
    def row(symbol, ident, ms, price, control=False):
        event=start+timedelta(milliseconds=ms)
        return dict(symbol=symbol,event_id=ident,event_time=event,fetched_at=event,
                    price=price,volume=1,source='simulation',mode='sim',control=control)

    events=[row('AAA','older',-100,25),row('AAA','first',100,30),
            row('AAA','last',900,31),row('AAA','next',1010,32),
            row('BBB','unchecked',1200,20),row('AAA','clock',1500,99,True)]
    parquet.write_table(pa.Table.from_pylist(events),tmp_path/'committed.parquet',
                        use_deprecated_int96_timestamps=True)
    parquet.write_table(pa.Table.from_pylist([row('AAA','uncommitted',1900,500)]),tmp_path/'uncommitted.parquet')
    commit=tmp_path/'00000000000000000001.json'
    commit.write_text(json.dumps({'add': {'path':'committed.parquet','dataChange':True}}))
    quotes,samples=stock_quote_rows(tmp_path,commit,{'AAA'},start)
    assert [(q[0],q[1],q[4]) for q in quotes]==[('AAA','next',32),('BBB','unchecked',20)]
    assert samples=={('AAA',start):(start+timedelta(milliseconds=900),31),
                     ('AAA',start+timedelta(seconds=1)):(start+timedelta(milliseconds=1010),32)}


def test_arrow_bars_preserve_all_ticks_and_event_time_order():
    from fintel_v6.gold.serving import aggregate_stock_bars
    start = datetime(2026,12,6,12,tzinfo=timezone.utc)
    def tick(ident, seconds, price, volume=None, kind='snapshot', control=False, symbol='AAA'):
        at=start+timedelta(seconds=seconds)
        return dict(symbol=symbol,event_id=ident,event_time=at,fetched_at=at,
                    price=price,volume=volume,volume_kind=kind,source='sim',mode='sim',control=control)
    rows = [tick('b',4,12,3,'trade'),tick('a',1,10,2,'trade'),
            tick('c',8,9,999),tick('d',61,15),tick('clock',5,100,control=True),
            tick('e',5,7,symbol='BBB')]
    first,second,other = aggregate_stock_bars(rows)
    assert (first.open,first.high,first.low,first.close,first.tick_count,first.volume)==(10,12,9,9,3,5)
    assert first.last.event_id=='c'
    assert first.bar.start==start and first.bar.end==start+timedelta(minutes=1)
    assert second.tick_count==1 and second.volume is None and second.open==15
    assert other.symbol=='BBB' and other.tick_count==1
    assert sum(b.tick_count for b in (first,second,other))==5
