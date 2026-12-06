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
