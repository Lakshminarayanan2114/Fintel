"""Streamlit dashboard: one historical-to-current market timeline, no sentiment carry-forward."""
import os
from bisect import bisect_right
from datetime import datetime, time, timedelta
import json
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st
from fintel_v5.db import connect
from fintel_v5.companies import COMPANIES
from fintel_v5.settings import IST, DATA, now, session_open, parse_time
from fintel_v5.core import freshness

st.set_page_config(page_title='FinTel V5',page_icon='📈',layout='wide')
st.markdown("""<style>
.block-container{padding-top:1.6rem;padding-bottom:2rem;max-width:1600px}
[data-testid=stMetricValue]{font-size:1.7rem}
[data-testid=stDataFrame]{font-size:1rem}
</style>""",unsafe_allow_html=True)

@st.cache_data(ttl=8,show_spinner=False,max_entries=64)
def query(sql,params=()):
    with connect() as c:
        with c.cursor() as cur:
            cur.execute(sql,params)
            cols=[d.name for d in cur.description]
            return pd.DataFrame(cur.fetchall(),columns=cols)

def dates(df,*names):
    for n in names:
        if n in df.columns:
            df[n]=pd.to_datetime(df[n],utc=True).dt.tz_convert('Asia/Kolkata')
    return df

def bounds(start,end):
    return datetime.combine(start,time.min,IST),datetime.combine(end+timedelta(days=1),time.min,IST)

def plot_time(t):
    # Plotly receives IST wall-clock labels only after explicit conversion; avoid browser timezone shifting.
    return pd.Timestamp(t).tz_convert('Asia/Kolkata').tz_localize(None)

def timeline(symbol,start,end,asof):
    lo,hi=bounds(start,end)
    prices=dates(query("""SELECT event_time,price,source,resolution,fetched_at FROM market_prices
        WHERE symbol=%s AND event_time>=%s AND event_time<%s ORDER BY event_time""",(symbol,lo,hi)), 'event_time','fetched_at')
    news=dates(query("""SELECT article_id,headline,url,source,published_at,available_at,sentiment,score,confidence,category
        FROM canonical_news WHERE symbol=%s AND published_at>=%s AND published_at<%s AND available_at<=%s
        ORDER BY published_at,article_id""",(symbol,lo,hi,asof)), 'published_at','available_at')
    prices=prices[prices.event_time<=asof].sort_values('event_time')
    times=list(prices.event_time)
    values=list(prices.price)
    source=list(prices.source)
    tolerance=int(os.getenv('MARKER_TOLERANCE_SECONDS','120'))
    active=session_open(asof)
    fig=make_subplots(rows=2,cols=1,shared_xaxes=True,row_heights=[0.83,0.17],vertical_spacing=0.03)
    for current,color,label in [(False,'#687588','Historical price'),(True,'#2563eb','Current session price')]:
        xs,ys=[],[]
        previous=None
        for t,p in zip(times,values):
            is_current=active and t.date()==asof.date()
            if is_current!=current: continue
            if previous is not None and (t-previous).total_seconds()>120:
                xs.append(t);ys.append(None)
            xs.append(t);ys.append(p);previous=t
        if xs:
            fig.add_trace(go.Scatter(x=[plot_time(t) for t in xs],y=ys,mode='lines+markers',marker={'size':2},line={'color':color,'width':2},name=label,connectgaps=False,hovertemplate='%{x|%d %b %H:%M IST}<br>₹%{y:,.2f}<extra>'+label+'</extra>'),row=1,col=1)
    colors={'positive':'#15803d','neutral':'#c08425','negative':'#b91c1c'}
    unmatched=0
    for label,color in colors.items():
        aligned_x,aligned_y,aligned_hover=[],[],[]
        unaligned_x,unaligned_hover=[],[]
        for n in news[news.sentiment==label].itertuples():
            t=n.published_at
            idx=bisect_right(times,t)-1
            state=freshness(t,n.available_at,asof,int(os.getenv('FRESH_NEWS_MINUTES','15')))
            hover=[n.headline,n.source,round(n.score,3),round(n.confidence,3),n.available_at.strftime('%d %b %H:%M:%S IST'),state]
            if idx>=0 and times[idx].date()==t.date() and session_open(t) and 0<=(t-times[idx]).total_seconds()<=tolerance:
                aligned_x.append(t);aligned_y.append(values[idx]);aligned_hover.append(hover+[times[idx].strftime('%H:%M:%S IST')])
            else:
                unaligned_x.append(t);unaligned_hover.append(hover+['No corresponding market observation']);unmatched+=1
        common='%{customdata[0]}<br>%{customdata[1]}<br>Published %{x|%d %b %H:%M IST}<br>Sentiment score %{customdata[2]} · confidence %{customdata[3]}<br>Available %{customdata[4]}<br>%{customdata[5]}<br>%{customdata[6]}<extra></extra>'
        fig.add_trace(go.Scatter(x=[plot_time(t) for t in aligned_x],y=aligned_y,customdata=aligned_hover,mode='markers',name=label.title()+' news',legendgroup=label,marker={'size':10,'color':color,'symbol':'diamond','line':{'color':'white','width':1}},hovertemplate=common),row=1,col=1)
        fig.add_trace(go.Scatter(x=[plot_time(t) for t in unaligned_x],y=[label.title()]*len(unaligned_x),customdata=unaligned_hover,mode='markers',name=label.title()+' news (unmatched)',legendgroup=label,showlegend=False,marker={'size':8,'color':color},hovertemplate=common),row=2,col=1)
    if active and start<=asof.date()<=end:
        opening=datetime.combine(asof.date(),time(9,15),IST)
        fig.add_vrect(x0=plot_time(opening).isoformat(),x1=plot_time(asof).isoformat(),fillcolor='#16a34a',opacity=0.05,line_width=0,row=1,col=1)
        fig.add_vline(x=plot_time(opening).isoformat(),line_dash='dash',line_color='#15803d',row='all',col=1)
    fig.update_yaxes(title_text='Price (INR)',row=1,col=1)
    fig.update_yaxes(title_text='Unmatched news',categoryorder='array',categoryarray=['Negative','Neutral','Positive'],row=2,col=1)
    fig.update_xaxes(title_text='Publication / market timestamp (IST)',row=2,col=1)
    fig.update_layout(template='plotly_white',height=560,margin={'l':45,'r':15,'t':20,'b':30},hovermode='closest',legend={'orientation':'h','y':1.07,'x':0},uirevision=f'{symbol}:{start}:{end}')
    st.plotly_chart(fig,use_container_width=True,key=f'timeline-{symbol}-{start}-{end}',config={'displaylogo':False,'scrollZoom':True})
    st.caption('Minute-bar closes supplied by Yahoo Finance (may be delayed), not exchange trade ticks. Grey = historical; blue = current session. News uses publication time and the last available matching bar within tolerance. Unmatched or outside-session articles are in the lower strip, not attached to a price. Associations are not causal.')
    if prices.empty: st.info('No market observations for this range. News remains independent.')
    if not news.empty:
        news['freshness']=[freshness(p,a,asof,int(os.getenv('FRESH_NEWS_MINUTES','15'))) for p,a in zip(news.published_at,news.available_at)]
        display=news[['published_at','headline','sentiment','score','confidence','source','available_at','freshness','url']].sort_values('published_at',ascending=False)
        st.dataframe(display,hide_index=True,use_container_width=True,column_config={'url':st.column_config.LinkColumn('Article'),'published_at':st.column_config.DatetimeColumn('Published (IST)',format='DD MMM HH:mm'),'available_at':st.column_config.DatetimeColumn('Available (IST)',format='DD MMM HH:mm')})
        selected=st.selectbox('Inspect event reaction',options=news.article_id.tolist(),format_func=lambda x:news.loc[news.article_id==x,'headline'].iloc[0],key='event-select')
        event=news.loc[news.article_id==selected].iloc[0]
        t=event.published_at
        idx=bisect_right(times,t)-1
        reaction=[]
        if idx>=0 and times[idx].date()==t.date() and session_open(t) and (t-times[idx]).total_seconds()<=tolerance:
            for minutes in (5,15,30,60):
                target=t+timedelta(minutes=minutes)
                j=bisect_right(times,target)-1
                # Do not report a horizon until wall clock and corresponding market observations reach it.
                value=None
                if target<=asof and j>=0 and times[-1]>=target and times[j].date()==t.date() and session_open(target) and 0<=(target-times[j]).total_seconds()<=tolerance:
                    value=(values[j]/values[idx]-1)*100
                reaction.append({'Horizon (minutes)':minutes,'Observed return (%)':value})
        if reaction:
            st.dataframe(pd.DataFrame(reaction),hide_index=True)
            st.caption('Retrospective observed returns relative to last completed pre-event bar; not causal or benchmark-adjusted. Unavailable horizons remain blank.')

def market_overview(asof):
    df=dates(query("""SELECT DISTINCT ON(symbol) symbol,event_time,price,source FROM market_prices WHERE event_time<=%s ORDER BY symbol,event_time DESC""",(asof,)),'event_time')
    if not df.empty:
        df['age_seconds']=(pd.Timestamp(asof)-df.event_time).dt.total_seconds().astype(int)
        df['status']=['Closed / last observation' if not session_open(asof) else ('Current' if age<=int(os.getenv('STOCK_MAX_AGE_SECONDS','180')) else 'Stale / delayed') for age in df.age_seconds]
    st.dataframe(df,use_container_width=True,hide_index=True)
    lo,hi=bounds(asof.date(),asof.date())
    counts=query("""SELECT sentiment,count(DISTINCT article_id) AS n FROM canonical_news WHERE published_at>=%s AND published_at<%s AND available_at<=%s GROUP BY sentiment""",(lo,hi,asof))
    labels=dict(zip(counts.sentiment,counts.n))
    a,b,c,d=st.columns(4)
    a.metric('Companies observed',len(df));b.metric('Positive today',labels.get('positive',0));c.metric('Neutral today',labels.get('neutral',0));d.metric('Negative today',labels.get('negative',0))
    latest=dates(query("""SELECT symbol,published_at,headline,sentiment,score,source,url FROM canonical_news WHERE published_at>=%s AND published_at<=%s AND available_at<=%s ORDER BY published_at DESC LIMIT 100""",(lo,asof,asof)),'published_at')
    st.subheader('Current-day news')
    if latest.empty: st.info('No current-day news; historical news is available under Analytics.')
    else: st.dataframe(latest,hide_index=True,use_container_width=True,column_config={'url':st.column_config.LinkColumn('Article')})
    st.subheader('Independent alerts')
    st.dataframe(dates(query("SELECT kind,symbol,event_time,detail,created_at FROM alerts ORDER BY created_at DESC LIMIT 100"),'event_time','created_at'),hide_index=True,use_container_width=True)

def audit():
    totals=query("""SELECT coalesce(sum(kafka_records),0) AS kafka_records,coalesce(sum(stock_new),0) AS stock_new,coalesce(sum(stock_repeated),0) AS stock_repeated,coalesce(sum(stock_corrected),0) AS stock_corrected,coalesce(sum(news_new),0) AS news_new,coalesce(sum(news_mappings),0) AS news_mappings,coalesce(sum(news_duplicates),0) AS news_duplicates,coalesce(sum(invalid_records),0) AS invalid_records FROM audit_batches""").iloc[0]
    cols=st.columns(4)
    for i,(label,value) in enumerate([('Kafka records processed',totals.kafka_records),('Unique market observations',totals.stock_new),('Repeated stock records',totals.stock_repeated),('Price corrections',totals.stock_corrected),('Unique articles',totals.news_new),('Article-symbol mappings',totals.news_mappings),('Semantic duplicate mappings',totals.news_duplicates),('Invalid records',totals.invalid_records)]):
        cols[i%4].metric(label,f'{int(value):,}')
    st.caption('Counts come from committed batch input records, not overlapping window counts. No watermark-based late-record drops; late observations recompute their windows.')
    heartbeats=[]
    for path in sorted(DATA.glob('*.health.json')):
        try:
            row=json.loads(path.read_text())
            try:
                os.kill(int(row.get('child_pid',row['pid'])),0)
            except (OSError,ValueError,KeyError):
                row['status']='not running'
            row['heartbeat_age_seconds']=int((now()-parse_time(row['updated_at'])).total_seconds())
            heartbeats.append(row)
        except (OSError,ValueError,KeyError): pass
    st.subheader('Service health and Kafka lag')
    st.dataframe(pd.DataFrame(heartbeats),hide_index=True,use_container_width=True)
    st.subheader('Host and NLP telemetry')
    try:
        import psutil
        a,b,c=st.columns(3)
        a.metric('CPU utilization',f'{psutil.cpu_percent(interval=None):.1f}%')
        b.metric('RAM utilization',f'{psutil.virtual_memory().percent:.1f}%')
        c.metric('Disk utilization',f'{psutil.disk_usage(str(DATA)).percent:.1f}%')
    except ImportError: st.caption('Host telemetry unavailable')
    st.subheader('Latest committed batches')
    batches=dates(query("SELECT *,extract(epoch FROM completed_at-started_at) AS duration_seconds FROM audit_batches ORDER BY completed_at DESC LIMIT 300"),'started_at','completed_at')
    st.dataframe(batches,hide_index=True,use_container_width=True)
    st.subheader('Data availability latency')
    st.dataframe(query("""SELECT 'stock' AS stream,round(avg(extract(epoch FROM available_at-fetched_at))::numeric,2) AS avg_seconds FROM stock_observations WHERE fetched_at>now()-interval '1 day' UNION ALL SELECT 'news',round(avg(extract(epoch FROM available_at-fetched_at))::numeric,2) FROM news_articles WHERE fetched_at>now()-interval '1 day'"""),hide_index=True)

st.title('FinTel | Market Intelligence')
symbol=st.sidebar.selectbox('Company',list(COMPANIES),format_func=lambda s:f"{s} — {COMPANIES[s]['name']}")
today=now().date()
selected=st.sidebar.date_input('Chart date range (IST)',value=(today-timedelta(days=4),today),max_value=today)
if not isinstance(selected,(tuple,list)) or len(selected)!=2:
    st.info('Select a start and end date.');st.stop()
start,end=selected
if end<start or (end-start).days>31:
    st.warning('Select a valid date range of at most 32 calendar days.');st.stop()
auto=st.sidebar.checkbox('Auto refresh (10 seconds)',value=True)

@st.fragment(run_every='10s' if auto else None)
def render():
    asof=now()
    st.caption(f"{asof:%d %b %Y · %H:%M:%S} IST | {'Regular session open' if session_open(asof) else 'Outside regular session'} | Provider data may be delayed")
    try:
        dashboard,analytics,audit_tab=st.tabs(['Dashboard','Analytics','Audit'])
        with dashboard: market_overview(asof)
        with analytics:
            st.subheader(symbol+' — historical to current market timeline')
            timeline(symbol,start,end,asof)
        with audit_tab: audit()
    except Exception as e:
        st.error(f'Dashboard query failed: {type(e).__name__}. Check database, schema and service logs.')

render()
