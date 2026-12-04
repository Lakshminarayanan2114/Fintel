"""Streamlit dashboard: one historical-to-current market timeline, no sentiment carry-forward."""
import os
from datetime import datetime, time, timedelta
import json
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from fintel_v5.db import connect
from fintel_v5.companies import COMPANIES
from fintel_v5.settings import IST, DATA, now, session_open, parse_time
from fintel_v5.event_analysis import MarketSeries, HORIZONS, session_bounds, nearby_session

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

def fmt_price(v):
    return '—' if v is None else f'₹{v:,.2f}'

def fmt_return(v):
    return '—' if v is None else f'{v:+.2f}%'

COLORS = {'positive':'#15803d','neutral':'#b7791f','negative':'#c53030'}

def add_price_trace(fig, pairs, label, color):
    if not pairs:
        return
    xs, ys = [], []
    previous = None
    for t,p in pairs:
        if previous is not None and (t-previous).total_seconds()>120:
            xs.append(None); ys.append(None)
        xs.append(plot_time(t)); ys.append(p)
        previous=t
    fig.add_trace(go.Scatter(x=xs,y=ys,mode='lines+markers',marker={'size':2},
        line={'color':color,'width':2},name=label,connectgaps=False,
        hovertemplate='%{x|%d %b %H:%M IST}<br>₹%{y:,.2f}<extra>'+label+'</extra>'))

def chart_style(fig,revision,mode):
    fig.update_layout(template='plotly_white',height=445,margin={'l':55,'r':22,'t':45,'b':35},
        hovermode='closest',legend={'orientation':'h','y':1.13,'x':0,'font':{'size':11}},
        uirevision=revision,plot_bgcolor='#ffffff',paper_bgcolor='#ffffff',
        font={'family':'Arial, sans-serif','color':'#243247','size':12})
    fig.update_yaxes(title_text='Price (INR)',tickprefix='₹',tickformat=',.2f',
        gridcolor='#e9edf2',zeroline=False,fixedrange=False,automargin=True)
    fig.update_xaxes(title_text='Market time (IST)',type='date',showgrid=False,automargin=True,
        tickformat='%H:%M' if mode!='History' else '%d %b<br>%H:%M')

def render_chart(series,news,analyses,symbol,mode,start,end,asof,event=None):
    fig=go.Figure()
    pairs=list(zip(series.times,series.values))
    active=session_open(asof)
    if mode=='News reaction':
        r=analyses[event.article_id]
        if r['anchor'] is None:
            st.info(r['status']+'. The article remains in the news table; no price or return is invented.')
            return
        anchor_t,anchor_p=r['anchor']
        reference=r['reference']
        opening,closing=session_bounds(r['session_day'])
        lo=max(opening,reference-timedelta(minutes=30)) if r['kind']=='intraday' else opening
        hi=min(closing,asof,reference+timedelta(minutes=60))
        visible=[(t,p) for t,p in pairs if lo<=t<=hi]
        if not visible:
            st.info('No market observations available for this event window.')
            return
        add_price_trace(fig,visible,'Observed price','#2563eb')
        pivot=event.published_at if r['kind']=='intraday' else anchor_t
        x=plot_time(pivot)
        if lo<pivot:
            fig.add_vrect(x0=plot_time(lo),x1=x,fillcolor='#64748b',opacity=.06,line_width=0)
        if pivot<hi:
            fig.add_vrect(x0=x,x1=plot_time(hi),fillcolor='#2563eb',opacity=.045,line_width=0)
        fig.add_vline(x=x.isoformat(),line_dash='dash',line_color=COLORS.get(event.sentiment,'#64748b'))
        fig.add_hline(y=anchor_p,line_dash='dot',line_color='#94a3b8')
        label='Publication' if r['kind']=='intraday' else 'First observed next-session bar (not publication)'
        fig.add_trace(go.Scatter(x=[x],y=[anchor_p],mode='markers',
            marker={'size':13,'symbol':'diamond','color':COLORS.get(event.sentiment,'#64748b'),'line':{'color':'white','width':1}},
            name=label,customdata=[[event.headline,anchor_t.strftime('%d %b %H:%M:%S IST')]],
            hovertemplate='%{customdata[0]}<br>Reference bar %{customdata[1]}<br>₹%{y:,.2f}<extra>'+label+'</extra>'))
        chart_style(fig,f'{symbol}:event:{event.article_id}',mode)
        fig.update_xaxes(range=[plot_time(lo),plot_time(max(hi,lo+timedelta(minutes=1)))])
        st.plotly_chart(fig,use_container_width=True,key=f'event-chart-{symbol}-{event.article_id}',config={'displaylogo':False,'scrollZoom':True})
        st.caption('Shading: before/after the selected reference. Only observed minute closes are plotted; missing observations remain gaps.')
        return

    visible=[(t,p) for t,p in pairs if start<=t.date()<=end]
    for current,color,label in [(False,'#64748b','Historical price'),(True,'#2563eb','Current session price')]:
        add_price_trace(fig,[(t,p) for t,p in visible if (active and t.date()==asof.date())==current],label,color)
    if mode=='History':
        bx,by=[],[]
        for (t0,p0),(t1,p1) in zip(visible,visible[1:]):
            if t0.date()==t1.date() or nearby_session(t0.date(),1)!=t1.date():
                continue
            close=session_bounds(t0.date())[1]
            first=session_bounds(t1.date())[0]+timedelta(minutes=1)
            if (close-t0).total_seconds()<=120 and 0<=(t1-first).total_seconds()<=120:
                bx.extend([plot_time(t0),plot_time(t1),None]); by.extend([p0,p1,None])
        if bx:
            fig.add_trace(go.Scatter(x=bx,y=by,mode='lines',name='Session transition (no overnight trades)',
                line={'color':'#94a3b8','width':1.4,'dash':'dot'},hoverinfo='skip'))
        holidays=[x.strip() for x in os.getenv('NSE_HOLIDAYS','').split(',') if x.strip()]
        breaks=[dict(bounds=['sat','mon']),dict(bounds=[15+31/60,9.25],pattern='hour')]
        if holidays:
            breaks.append(dict(values=holidays,dvalue=86400000))
        fig.update_xaxes(rangebreaks=breaks)
    matched=[n for n in news.itertuples() if analyses[n.article_id]['kind']=='intraday' and analyses[n.article_id]['anchor'] is not None]
    for label,color in COLORS.items():
        items=[n for n in matched if n.sentiment==label]
        if not items: continue
        fig.add_trace(go.Scatter(x=[plot_time(n.published_at) for n in items],
            y=[analyses[n.article_id]['anchor'][1] for n in items],
            mode='markers',name=label.title()+' news',marker={'color':color,'size':10,'symbol':'diamond','line':{'color':'white','width':1}},
            customdata=[[n.headline,n.source,n.score,analyses[n.article_id]['anchor'][0].strftime('%H:%M:%S IST')] for n in items],
            hovertemplate='%{customdata[0]}<br>%{customdata[1]}<br>Published %{x|%d %b %H:%M IST}<br>Sentiment %{customdata[2]:+.2f}<br>Reference bar %{customdata[3]} · ₹%{y:,.2f}<extra></extra>'))
        if mode=='Live session' and len(matched)<=12:
            for n in items:
                fig.add_vline(x=plot_time(n.published_at).isoformat(),line_color=color,line_dash='dot',opacity=.45)
    if mode=='History' and active and start<=asof.date()<=end:
        fig.add_vline(x=plot_time(session_bounds(asof.date())[0]).isoformat(),line_color='#2563eb',line_dash='dash',opacity=.65)
    chart_style(fig,f'{symbol}:{mode}:{start}:{end}',mode)
    if mode=='Live session':
        lo,hi=session_bounds(start)
        fig.update_xaxes(range=[plot_time(lo),plot_time(hi)])
    st.plotly_chart(fig,use_container_width=True,key=f'overview-chart-{symbol}-{mode}-{start}-{end}',config={'displaylogo':False,'scrollZoom':True})
    if not visible: st.info('No stored market observations in this range.')
    st.caption(f'{len(matched)} intraday news markers · {len(news)-len(matched)} other articles in the table. Off-session news is not attached to the price line. Select News reaction to inspect an individual article.')

def timeline(symbol,start,end,asof):
    mode=st.radio('Analysis view',['Live session','History','News reaction'],horizontal=True,key='analytics-view')
    if mode=='Live session':
        start=end=asof.date()
    # Extra context is for overnight matching only; charts and article lists respect the selected range.
    lo,hi=bounds(start,end)
    extended_lo=lo-timedelta(days=14)
    extended_hi=min(hi+timedelta(days=14),asof)
    prices=dates(query("""SELECT event_time,price FROM market_prices
        WHERE symbol=%s AND event_time>=%s AND event_time<%s AND event_time<=%s
          AND available_at<=%s AND resolution='1m' ORDER BY event_time""",
        (symbol,extended_lo,extended_hi,asof,asof)),'event_time')
    news=dates(query("""SELECT article_id,headline,url,source,published_at,available_at,sentiment,score,confidence,category
        FROM canonical_news WHERE symbol=%s AND published_at>=%s AND published_at<%s AND available_at<=%s AND published_at<=%s
        ORDER BY published_at DESC,article_id""",(symbol,lo,hi,asof,asof)),'published_at','available_at')
    series=MarketSeries(zip(prices.event_time,prices.price),asof,int(os.getenv('MARKER_TOLERANCE_SECONDS','120')))
    analyses={n.article_id:series.analyze(n.published_at) for n in news.itertuples()}
    shown=[(t,p) for t,p in zip(series.times,series.values) if start<=t.date()<=end]
    matched=sum(r['anchor'] is not None and r['kind']=='intraday' for r in analyses.values())
    next_session=sum(r['anchor'] is not None and r['kind']=='next_session' for r in analyses.values())
    if mode!='News reaction':
        a,b,c,d=st.columns(4)
        a.metric('Latest displayed close',fmt_price(shown[-1][1] if shown else None))
        b.metric('News articles',len(news))
        c.metric('Intraday matches',matched)
        d.metric('Other articles',len(news)-matched)
        if shown:
            st.caption('Latest displayed observation: '+shown[-1][0].strftime('%d %b %H:%M:%S IST')+' · Provider may be delayed')
        render_chart(series,news,analyses,symbol,mode,start,end,asof)
    else:
        if news.empty:
            st.info('No canonical news for this company and date range. Choose another range or company.')
        else:
            selection_labels={n.article_id:f"{n.published_at:%d %b %H:%M} · {n.sentiment.title()} · {n.headline}" for n in news.itertuples()}
            selected=st.selectbox('Select a news event to focus the chart',list(selection_labels),
                format_func=selection_labels.__getitem__,key=f'event-focus-{symbol}')
            event=news.loc[news.article_id==selected].iloc[0]
            r=analyses[selected]
            st.markdown('**'+str(event.headline).replace('*','\\*')+'**')
            st.caption(f"{event.published_at:%d %b %Y %H:%M:%S} IST · {event.source} · {event.sentiment.title()} · Score {event.score:+.2f} · Confidence {event.confidence:.0%}")
            st.caption('Available to FinTel: '+event.available_at.strftime('%d %b %H:%M:%S IST')+' · '+r['status'])
            if r['kind']=='next_session':
                st.info('Outside trading hours: the chart and horizon returns start at the first observed bar of the next configured session, NOT the original publication time. This is a separate retrospective comparison.')
            a,b,c,d,e=st.columns(5)
            a.metric('Reference close',fmt_price(r['anchor'][1] if r['anchor'] else None))
            for col,h in zip((b,c,d,e),HORIZONS):
                col.metric(f'+{h} min',fmt_return(r['returns'][h]))
            if r['kind']=='next_session':
                st.caption('Prior near-close → first observed next-session close: '+fmt_return(r['overnight_gap']))
            else:
                st.caption('30-minute pre-event movement: '+fmt_return(r['pre_return']))
            render_chart(series,news,analyses,symbol,mode,start,end,asof,event)
    st.subheader('News & observed market reactions')
    st.caption(f'{matched} intraday matches · {next_session} next-session matches · {len(news)-matched-next_session} unavailable or pending. Choose News reaction above to inspect a headline.')
    if not news.empty:
        table=[]
        for n in news.itertuples():
            r=analyses[n.article_id]
            row={'Published (IST)':n.published_at.strftime('%d %b %Y %H:%M:%S'),
                'Headline':n.headline,'Sentiment':n.sentiment.title(),'Score':float(n.score),
                'Match':r['status'],'Reference (IST)':r['anchor'][0].strftime('%d %b %H:%M:%S') if r['anchor'] else None,
                'Reference price':r['anchor'][1] if r['anchor'] else None,
                **{f'+{h}m (%)':r['returns'][h] for h in HORIZONS},
                'Session gap (%)':r['overnight_gap'],
                'Available (IST)':n.available_at.strftime('%d %b %Y %H:%M:%S'),'Source':n.source,'Article':n.url}
            table.append(row)
        frame=pd.DataFrame(table)
        config={'Headline':st.column_config.TextColumn('Headline',width='large'),
                'Article':st.column_config.LinkColumn('Article'),
                'Reference price':st.column_config.NumberColumn('Reference price',format='%.2f'),
                'Score':st.column_config.NumberColumn('Score',format='%+.2f')}
        config.update({f'+{h}m (%)':st.column_config.NumberColumn(f'+{h}m (%)',format='%+.2f') for h in HORIZONS})
        config['Session gap (%)']=st.column_config.NumberColumn('Session gap (%)',format='%+.2f')
        def return_color(v):
            if pd.isna(v) or v==0: return ''
            return 'color: #15803d' if v>0 else 'color: #c53030'
        styled=frame.style.map(return_color,subset=[f'+{h}m (%)' for h in HORIZONS]+['Session gap (%)'])
        st.dataframe(styled,hide_index=True,use_container_width=True,height=min(380,90+35*len(frame)),column_config=config)
    else:
        st.info('No news for the selected company and dates.')
    st.caption('Returns compare observed minute closes; they are not causal effects or benchmark-adjusted returns. Off-session horizons start at the first observed next-session bar. Missing or unfinished horizons stay blank. Historical prices may include subsequent provider corrections.')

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
selected=st.sidebar.date_input('History / event date range (IST)',value=(today-timedelta(days=4),today),max_value=today)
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
            st.subheader(symbol+' | Price & news analytics')
            timeline(symbol,start,end,asof)
        with audit_tab: audit()
    except Exception as e:
        st.error(f'Dashboard query failed: {type(e).__name__}. Check database, schema and service logs.')

render()
