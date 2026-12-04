"""Retrospective event-to-market alignment, independent of Streamlit and PostgreSQL."""
from bisect import bisect_left, bisect_right
from datetime import datetime, time, timedelta
from .settings import IST, parse_time, session_open

HORIZONS = (5, 15, 30, 60)

def session_bounds(day):
    return datetime.combine(day, time(9, 15), IST), datetime.combine(day, time(15, 30), IST)

def trading_day(day):
    return session_open(session_bounds(day)[0])

def nearby_session(day, direction):
    for i in range(1, 15):
        candidate = day + timedelta(days=i * direction)
        if trading_day(candidate):
            return candidate
    return None

class MarketSeries:
    def __init__(self, observations, asof, tolerance=120):
        self.asof = parse_time(asof)
        self.tolerance = max(0, int(tolerance))
        rows = {}
        for timestamp, price in observations:
            t = parse_time(timestamp)
            if t <= self.asof and trading_day(t.date()):
                opening, closing = session_bounds(t.date())
                if opening < t <= closing and float(price) > 0:
                    rows[t] = float(price)
        self.times = sorted(rows)
        self.values = [rows[t] for t in self.times]

    def preceding(self, target, require_coverage=False):
        target = parse_time(target)
        opening, closing = session_bounds(target.date())
        if target > self.asof or not trading_day(target.date()) or not opening <= target <= closing:
            return None
        i = bisect_right(self.times, target) - 1
        if i < 0 or self.times[i].date() != target.date():
            return None
        if (target - self.times[i]).total_seconds() > self.tolerance:
            return None
        if require_coverage:
            j = bisect_left(self.times, target)
            if j >= len(self.times) or self.times[j].date() != target.date():
                return None
        return self.times[i], self.values[i]

    def first_bar(self, day):
        opening, closing = session_bounds(day)
        first_expected = opening + timedelta(minutes=1)
        i = bisect_left(self.times, first_expected)
        if i >= len(self.times):
            return None
        t = self.times[i]
        if t.date() != day or t > closing or (t - first_expected).total_seconds() > self.tolerance:
            return None
        return t, self.values[i]

    def analyze(self, publication):
        t = parse_time(publication)
        opening, closing = session_bounds(t.date())
        result = dict(publication=t, kind='intraday', session_day=t.date(),
                      anchor=None, reference=None, prior_close=None, overnight_gap=None,
                      pre_return=None, returns={h: None for h in HORIZONS},
                      status='No matching market observation')
        if t > self.asof:
            result['status'] = 'Publication not yet reached'
            return result
        if session_open(t):
            anchor = self.preceding(t)
            if anchor is None:
                return result
            reference = t
            result['status'] = 'Intraday matched'
            before = self.preceding(t - timedelta(minutes=30))
            if before:
                result['pre_return'] = (anchor[1] / before[1] - 1) * 100
        else:
            result['kind'] = 'next_session'
            day = t.date() if trading_day(t.date()) and t < opening else nearby_session(t.date(), 1)
            result['session_day'] = day
            if day is None:
                result['status'] = 'Next configured session unknown'
                return result
            first_expected = session_bounds(day)[0] + timedelta(minutes=1)
            if self.asof < first_expected:
                result['status'] = 'Waiting for next session'
                return result
            anchor = self.first_bar(day)
            if anchor is None:
                result['status'] = 'Next-session opening bars unavailable'
                return result
            reference = anchor[0]
            result['status'] = 'Next session matched'
            prior = nearby_session(day, -1)
            if prior is not None:
                prior_close = self.preceding(session_bounds(prior)[1])
                if prior_close:
                    result['prior_close'] = prior_close
                    result['overnight_gap'] = (anchor[1] / prior_close[1] - 1) * 100
        result['anchor'] = anchor
        result['reference'] = reference
        for horizon in HORIZONS:
            target = reference + timedelta(minutes=horizon)
            match = self.preceding(target, require_coverage=True)
            if match:
                result['returns'][horizon] = (match[1] / anchor[1] - 1) * 100
        return result
