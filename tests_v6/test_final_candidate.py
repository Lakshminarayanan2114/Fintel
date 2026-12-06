from datetime import datetime, timezone, timedelta

from fintel_v6.silver import models
from fintel_v6.gold.serving import quote_rows_from_records


def test_exact_prediction_lru_and_mutation_isolation(monkeypatch):
    calls=[]
    def infer(texts):
        calls.append(list(texts))
        return [dict(sentiment='neutral',positive=.1,negative=.1,neutral=.8,score=0.) for _ in texts]
    monkeypatch.setattr(models,'_infer',infer)
    monkeypatch.setenv('V6_FINBERT_CACHE_SIZE','2')
    models._PREDICTIONS.clear()
    try:
        stats={}
        first=models.finbert(['a','a','b'],metrics=stats)
        assert calls==[['a','b']]
        assert stats==dict(finbert_inferred=2,finbert_cache_hits=1)
        first[0]['score']=100
        assert models.finbert(['a'])[0]['score']==0.
        models.finbert(['c'])
        models.finbert(['b'])
        assert calls==[['a','b'],['c'],['b']]
        assert len(models._PREDICTIONS)==2
    finally:
        models._PREDICTIONS.clear()


def test_quote_sampling_reuses_rows_without_mutating_timestamps():
    now=datetime(2026,12,6,12,0,tzinfo=timezone.utc)
    row=dict(symbol='TEST',event_id='one',event_time=now.replace(tzinfo=None),
             fetched_at=now.replace(tzinfo=None),price=100.,volume=None,
             source='sim',mode='sim',control=False)
    newer=dict(row,event_id='two',event_time=now+timedelta(milliseconds=100),price=101.)
    quotes,samples=quote_rows_from_records([row,newer],{'TEST'},now-timedelta(seconds=1))
    assert quotes[0][1]=='two'
    assert samples[('TEST',now)][1]==101.
    assert row['event_time'].tzinfo is None
