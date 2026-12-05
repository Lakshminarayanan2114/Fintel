"""Search-first dashboard; only the selected page executes its queries."""
import sys,time
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st
from fintel_v6.common.db import query
from fintel_v6.common.nse import subscribe,renew
from fintel_v6.common.settings import MODE,IST,now

st.set_page_config(page_title='FinTel V6',layout='wide')
st.markdown("""<style>.block-container{padding-top:1.4rem;max-width:1550px}
[data-testid="stMetric"]{border:1px solid #dde5ef;padding:12px;border-radius:8px}
[data-testid="stMetricLabel"]{font-size:14px} h1{font-size:1.8rem} h2{font-size:1.25rem}</style>""",unsafe_allow_html=True)
@st.cache_data(ttl=120,show_spinner=False)
def registry(q):
    pat='%'+q.strip()+'%'
    return query("""SELECT symbol,name FROM securities WHERE listed AND (symbol ILIKE %s OR name ILIKE %s)
        ORDER BY (upper(symbol)=upper(%s)) DESC,nifty50 DESC,symbol LIMIT 25""",(pat,pat,q.strip()))
@st.cache_data(ttl=2,show_spinner=False,max_entries=128)
def cached(sql,args=()): return query(sql,args)
def frame(rows): return pd.DataFrame(rows)
def display_time(v):
    if v is None: return '—'
    return v.astimezone(IST).strftime('%d %b %H:%M:%S IST')
st.title('FinTel | Market intelligence')
st.caption(('SIMULATION — synthetic prices, not actual exchange data' if MODE=='sim' else 'LIVE — provider observations; snapshots are not new trades')+' · India Standard Time')
q=st.text_input('Search any NSE-listed equity by ticker or company name',placeholder='e.g. SUZLON or Tata Power')
if 'symbol' not in st.session_state: st.session_state.symbol='RELIANCE'
try:
    if q.strip():
        matches=registry(q)
        if not matches: st.info('No matching listed equity.')
        exact=[r for r in matches if r['symbol'].casefold()==q.strip().casefold()]
        if exact and st.session_state.get('activated')!=exact[0]['symbol']:
            subscribe(exact[0]['symbol']); st.session_state.symbol=exact[0]['symbol']; st.session_state.activated=exact[0]['symbol']
        elif not exact:
            for r in matches[:8]:
                if st.button(r['symbol']+' · '+r['name'],key='pick-'+r['symbol']):
                    subscribe(r['symbol']); st.session_state.symbol=r['symbol']; st.session_state.activated=r['symbol']
    symbol=st.session_state.symbol
except Exception as exc:
    st.error('Registry/database unavailable: '+type(exc).__name__); st.stop()
def keepalive():
    if time.monotonic()-st.session_state.get('last_renew',-1e9)>120:
        renew(symbol); st.session_state.last_renew=time.monotonic()
page=st.radio('Navigation',['Dashboard','Analytics','Audit'],horizontal=True,label_visibility='collapsed')
@st.fragment(run_every='2s')
def overview():
    keepalive()
    last=cached('SELECT * FROM latest_market WHERE symbol=%s',(symbol,))
    states=cached('SELECT kind,status,detail,updated_at FROM provider_status WHERE symbol=%s',(symbol,))
    ref=cached('SELECT * FROM reference_prices WHERE symbol=%s',(symbol,))
    st.subheader(symbol)
    c=st.columns(4)
    c[0].metric('Latest price',f"₹{last[0]['price']:,.2f}" if last else 'Pending')
    c[1].metric('Previous close',f"₹{ref[0]['close']:,.2f}" if ref else '—')
    c[2].metric('Source',last[0]['source'] if last else 'Fetching')
    c[3].metric('Observed',display_time(last[0]['event_time']) if last else '—')
    if not last: st.info('Initial quote requested. Prices appear when a valid provider observation reaches Silver and serving.')
    samples=frame(cached("""SELECT sample_at,price FROM market_samples WHERE symbol=%s
        AND sample_at>=now()-interval '10 minutes' ORDER BY sample_at LIMIT 1200""",(symbol,)))
    if not samples.empty:
        chart=go.Figure(go.Scatter(x=pd.to_datetime(samples.sample_at,utc=True).dt.tz_convert(IST),y=samples.price,mode='lines+markers',name='Observed price',connectgaps=False))
        chart.update_layout(height=260,template='plotly_white',margin=dict(l=15,r=15,t=10,b=15),uirevision=symbol)
        st.plotly_chart(chart,use_container_width=True)
    if states: st.dataframe(frame(states),hide_index=True,use_container_width=True)
    news=cached("""SELECT headline,publisher,published_at,available_at,sentiment,round(score::numeric,3) AS score
        FROM news WHERE symbol=%s ORDER BY published_at DESC LIMIT 50""",(symbol,))
    if not news: st.info('No classified trusted articles yet. Discovery and NLP run independently.')
    else: st.dataframe(frame(news),hide_index=True,use_container_width=True)
    alerts=cached('SELECT created_at,score,price,price_time,status FROM alerts WHERE symbol=%s ORDER BY created_at DESC LIMIT 20',(symbol,))
    st.subheader('Preliminary informational alerts')
    if alerts: st.dataframe(frame(alerts),hide_index=True,use_container_width=True)
@st.fragment(run_every='3s')
def analytics(period):
    keepalive()
    st.subheader(symbol+' · Price and news sentiment')
    bars=frame(cached("""SELECT bar_end,close,volume,tick_count FROM market_bars WHERE symbol=%s
        AND bar_end>=now()-(%s * interval '1 hour') ORDER BY bar_end LIMIT 20000""",(symbol,period)))
    news=frame(cached("""SELECT headline,published_at,available_at,score,sentiment FROM news WHERE symbol=%s
        AND published_at>=now()-(%s * interval '1 hour') ORDER BY published_at LIMIT 500""",(symbol,period)))
    fig=make_subplots(rows=2,cols=1,shared_xaxes=True,row_heights=[.7,.3],vertical_spacing=.09)
    if not bars.empty:
        times=pd.to_datetime(bars.bar_end,utc=True).dt.tz_convert(IST)
        fig.add_trace(go.Scatter(x=times,y=bars.close,name='Market minute close',mode='lines+markers',connectgaps=False),row=1,col=1)
    if not news.empty:
        colors=news.sentiment.map({'positive':'#16816b','negative':'#b91c1c','neutral':'#64748b'})
        fig.add_trace(go.Scatter(x=pd.to_datetime(news.published_at,utc=True).dt.tz_convert(IST),y=news.score,text=news.headline,
            mode='markers',name='Published news',marker=dict(color=colors,size=9)),row=2,col=1)
    fig.update_layout(height=500,template='plotly_white',uirevision=symbol+str(period),margin=dict(l=15,r=15,t=20,b=15))
    fig.update_yaxes(title='Price (INR)',row=1,col=1); fig.update_yaxes(title='Sentiment',range=[-1,1],row=2,col=1)
    st.plotly_chart(fig,use_container_width=True)
    if MODE=='sim': st.caption('Simulated movements and actual news are not evidence of real price impact.')
    st.subheader('Finalized 5-minute Gold windows')
    joined=cached("""SELECT s.window_start,s.window_end,s.close,s.tick_count,s.volume,s.volatility,
        coalesce(j.news_count,0) AS news_count,j.avg_sentiment,j.price_change_pct FROM gold_stock s LEFT JOIN gold_join j
        USING(symbol,window_start) WHERE s.symbol=%s ORDER BY s.window_start DESC LIMIT 200""",(symbol,))
    if joined: st.dataframe(frame(joined),hide_index=True,use_container_width=True)
    else: st.info('Watermarked results become available after event-time progress.')
@st.fragment(run_every='5s')
def audit():
    rows=cached("""SELECT stage,count(*) AS batches,round(avg(duration_ms)::numeric,1) AS mean_ms,
        round(percentile_cont(.95) WITHIN GROUP (ORDER BY duration_ms)::numeric,1) AS p95_ms,
        round(max(duration_ms)::numeric,1) AS max_ms,
        count(*) FILTER(WHERE duration_ms>=2000) AS over_2s
        FROM batch_audit WHERE completed_at>=now()-interval '1 hour' GROUP BY stage ORDER BY stage""")
    st.subheader('Stage latency · last hour')
    st.dataframe(frame(rows),hide_index=True,use_container_width=True)
    st.subheader('Committed and failed attempts')
    st.dataframe(frame(cached("""SELECT audit_id,run_id,batch_id,stage,status,input_count,output_count,exact_duplicates,
        semantic_duplicates,rejected_count,late_records,watermark_dropped,started_at,completed_at,duration_ms,details
        FROM batch_audit ORDER BY audit_id DESC LIMIT 200""")),hide_index=True,use_container_width=True)
try:
    if page=='Dashboard': overview()
    elif page=='Analytics':
        period=st.radio('Time range',[1,4,24,168],format_func=lambda h:str(h)+' hours',horizontal=True)
        analytics(period)
    else: audit()
except Exception as exc:
    st.error('Data query failed: '+type(exc).__name__)
