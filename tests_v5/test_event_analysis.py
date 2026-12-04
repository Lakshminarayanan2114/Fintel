import pytest
from fintel_v5.event_analysis import MarketSeries
from fintel_v5.settings import parse_time

@pytest.fixture(autouse=True)
def fixed_calendar(monkeypatch):
    monkeypatch.setenv('NSE_HOLIDAYS','')

def ts(day, clock):
    return f'2025-02-{day:02d}T{clock}+05:30'

def test_intraday_and_future_horizons():
    s=MarketSeries([(ts(3,'10:00:00'),100),(ts(3,'10:30:00'),110),
                    (ts(3,'10:35:00'),112),(ts(3,'10:45:00'),115)],
                   ts(3,'10:45:00'))
    r=s.analyze(ts(3,'10:30:00'))
    assert r['status']=='Intraday matched'
    assert r['pre_return']==pytest.approx(10)
    assert r['returns'][5]==pytest.approx(100*(112/110-1))
    assert r['returns'][15]==pytest.approx(100*(115/110-1))
    assert r['returns'][30] is None

def test_intraday_missing_not_assigned_to_next_session():
    s=MarketSeries([(ts(3,'10:00:00'),100),(ts(4,'09:16:00'),120)],ts(4,'11:00:00'))
    r=s.analyze(ts(3,'11:00:00'))
    assert r['kind']=='intraday' and r['anchor'] is None

def test_overnight_has_explicit_reference_and_gap():
    s=MarketSeries([(ts(3,'15:30:00'),100),(ts(4,'09:16:00'),103),
                    (ts(4,'09:21:00'),104)],ts(4,'10:00:00'))
    r=s.analyze(ts(3,'20:00:00'))
    assert r['kind']=='next_session'
    assert r['reference']==parse_time(ts(4,'09:16:00'))
    assert r['overnight_gap']==pytest.approx(3)
    assert r['returns'][5]==pytest.approx(100*(104/103-1))

def test_premarket_no_invented_open():
    s=MarketSeries([(ts(3,'10:00:00'),100)],ts(3,'11:00:00'))
    r=s.analyze(ts(3,'08:00:00'))
    assert r['status']=='Next-session opening bars unavailable'

def test_weekend_skips_configured_holiday(monkeypatch):
    monkeypatch.setenv('NSE_HOLIDAYS','2025-02-10')
    s=MarketSeries([(ts(7,'15:30:00'),100),(ts(11,'09:16:00'),110)],ts(11,'11:00:00'))
    r=s.analyze(ts(8,'10:00:00'))
    assert r['session_day'].isoformat()=='2025-02-11'
    assert r['overnight_gap']==pytest.approx(10)

def test_no_return_without_horizon_coverage():
    s=MarketSeries([(ts(3,'10:00:00'),100),(ts(3,'10:04:00'),105)],ts(3,'11:00:00'))
    assert s.analyze(ts(3,'10:00:00'))['returns'][5] is None

def test_future_session_pending():
    s=MarketSeries([(ts(3,'15:30:00'),100)],ts(3,'22:00:00'))
    assert s.analyze(ts(3,'18:00:00'))['status']=='Waiting for next session'
