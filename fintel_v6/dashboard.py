"""FinTel production dashboard. Preview and processed results are never conflated."""
import sys,time,os
from html import escape
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from fintel_v6.common.db import query
from fintel_v6.common.nse import subscribe,renew
from fintel_v6.common.news import relevant,normalized
from fintel_v6.common.publisher import recent_limit
from fintel_v6.gold.provisional import current as provisional_window
from fintel_v6.common.settings import MODE,IST,now,flag,ACTIVE_LIMIT
from fintel_v6.audit.log import record

st.set_page_config(page_title='FinTel | Market intelligence',layout='wide')
st.markdown("""<style>.block-container{padding-top:1.1rem;max-width:1700px}
.stApp{background:#F5F7FA;color:#17263B}
[data-testid="stMetric"]{background:white}
[data-testid="stDataFrame"]{border:1px solid #DCE2E9;border-radius:5px}
.news-panel{background:#fff;border:1px solid #DCE2E9;border-radius:5px;padding:8px 12px;max-height:420px;overflow:auto}
.news-row{padding:8px 0;border-bottom:1px solid #E4E9EF;font-size:14px;line-height:1.4}
.news-row:last-child{border:0}
.news-row small{display:block;color:#64748B;font-size:12px}
.news-row a{color:#235C96;text-decoration:none;font-weight:500}
.news-row a:hover{text-decoration:underline}
[data-baseweb="tab-list"]{gap:6px}
[data-baseweb="tab"]{border:1px solid #DCE2E9;border-radius:14px;background:white;padding:4px 14px}
[data-baseweb="tab"][aria-selected="true"]{background:#235C96;color:white}

[data-testid="stMetric"]{border:1px solid #dbe4ee;padding:12px;border-radius:8px}
[data-testid="stMetricLabel"]{font-size:14px} h1{font-size:1.8rem} h2{font-size:1.25rem}
.market-overview dl{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:.6rem;margin:0 0 .5rem}
.market-overview dl>div{border:1px solid #dbe4ee;border-radius:8px;padding:.65rem;overflow-wrap:anywhere}
.market-overview dt{font-size:.875rem}.market-overview dd{margin:0;font-size:1.2rem;font-weight:600;font-variant-numeric:tabular-nums}
.market-overview p{margin:.25rem 0}.market-overview .observation{font-size:.85rem;color:#475569}
.market-overview .news-title{margin-top:.75rem}.market-overview a{color:#1d4ed8}
@media(max-width:750px){.market-overview dl{grid-template-columns:repeat(2,minmax(0,1fr))}}</style>""",unsafe_allow_html=True)
@st.cache_data(ttl=120,show_spinner=False,max_entries=128)
def registry(q):
    pat='%'+q.strip()+'%'
    return query("""SELECT symbol,name FROM securities WHERE listed AND (symbol ILIKE %s OR name ILIKE %s)
        ORDER BY (upper(symbol)=upper(%s)) DESC,nifty50 DESC,symbol LIMIT 25""",(pat,pat,q.strip()))
@st.cache_data(ttl=2,show_spinner=False,max_entries=128)
def cached(sql,args=()): return query(sql,args)
def frame(rows):
    df=pd.DataFrame(rows)
    for c in df.columns:
        if c.endswith('_at') or c.endswith('_time') or c in ('window_start','window_end','bar_end','sample_at'):
            if not df.empty: df[c]=pd.to_datetime(df[c],utc=True,errors='coerce').dt.tz_convert(IST)
    return df
def table(rows):
    df=(rows if isinstance(rows,pd.DataFrame) else frame(rows)).copy()
    for c in df.columns:
        if pd.api.types.is_datetime64_any_dtype(df[c]):
            df[c]=df[c].dt.strftime('%d %b %Y %H:%M:%S IST').fillna('—')
    st.dataframe(df,hide_index=True,width='stretch',column_config={'url':st.column_config.LinkColumn('Article',display_text='Open article')} if 'url' in df else None)
def fmt(v):
    return v.astimezone(IST).strftime('%d %b %H:%M:%S IST') if v is not None else '—'
def price(v):
    return f'₹{v:,.4f}' if v is not None else '—'
def chart_style(fig,h,key):
    fig.update_layout(height=h,template='plotly_white',uirevision=key,margin=dict(l=12,r=12,t=15,b=20),hovermode='x unified')
    return fig
st.title('FinTel | Market Intelligence')
st.caption('GOLD V6 · NSE  |  5-minute windows · 1-minute slide · 10-minute watermark')
st.caption(('SIMULATION · GBM synthetic prices, not actual trades' if MODE=='sim' else 'LIVE · provider observations')+' · IST')
if flag('V6_PREVIEW_ONLY'): st.warning('Diagnostic preview only: Silver and Gold are not running.')
elif flag('V6_REPLAY_ONLY'): st.info('Backlog recovery only: new producers are stopped.')
symbol=st.session_state.get('symbol')
def choose_company():
    global symbol
    q=st.text_input('Search any NSE-listed equity',placeholder='Enter ticker or company name',key='analytics_search')
    if q.strip():
        matches=registry(q)
        exact=[r for r in matches if r['symbol'].casefold()==q.strip().casefold()]
        if exact: chosen=exact[0]['symbol']
        elif matches:
            labels={r['symbol']:r['symbol']+' · '+r['name'] for r in matches}
            chosen=st.selectbox('Matching securities',list(labels),format_func=labels.get,index=None)
        else: chosen=None; st.info('No matching listed equity.')
        if chosen and st.session_state.get('activated')!=chosen:
            started,perf=now(),time.perf_counter()
            subscribe(chosen)
            st.session_state.symbol=chosen
            st.session_state.activated=chosen
            st.session_state.search_measure=dict(symbol=chosen,started=started,perf=perf,marks={},reported=False)
            st.session_state.last_renew=time.monotonic()
        symbol=chosen
    else:
        symbol=None
    return symbol

def search_mark(name,ready):
    measure=st.session_state.get('search_measure')
    if ready and measure and measure['symbol']==symbol and name not in measure['marks']:
        measure['marks'][name]=round((time.perf_counter()-measure['perf'])*1000,1)

def search_report():
    measure=st.session_state.get('search_measure')
    if not measure or measure['symbol']!=symbol:
        return
    required=('processed_price','price_chart','committed_news','provisional_correlation')
    pending=[k for k in required if k not in measure['marks']]
    elapsed=(time.perf_counter()-measure['perf'])*1000
    if pending:
        st.caption(f'Search elapsed {elapsed/1000:.1f}s · waiting for '+', '.join(pending))
    else:
        complete=max(measure['marks'].values())
        st.caption(f'Full processed search view: {complete/1000:.3f}s · '+('within 10s' if complete<=10000 else '10s target missed'))
    if not measure['reported'] and (not pending or elapsed>=10000):
        complete=max(measure['marks'].values()) if not pending else elapsed
        record('dynamic_search','browser-search-'+symbol,time.time_ns(),measure['started'],measure['perf'],
               status='SUCCESS' if not pending and complete<=10000 else 'SLA_MISSED',
               output_count=len(measure['marks']),component_ms=measure['marks'],pending=pending,
               complete_view_ms=complete if not pending else None,within_spec=not pending and complete<=10000)
        measure['reported']=True

def keepalive():
    if time.monotonic()-st.session_state.get('last_renew',-1e9)>120:
        renew(symbol); st.session_state.last_renew=time.monotonic()
def status_line():
    r=cached('SELECT run_id,status,started_at,completed_at FROM pipeline_runs ORDER BY started_at DESC LIMIT 1')
    st.caption('Last refreshed: '+fmt(now())+(' · Run: '+r[0]['status'] if r else ' · No run recorded'))
def processed_prices():
    return cached("""SELECT sample_at,price,event_time FROM (SELECT sample_at,price,event_time FROM market_samples
        WHERE symbol=%s ORDER BY sample_at DESC LIMIT 600) p ORDER BY sample_at""",(symbol,))
def discovery(all_symbols=False):
    where='' if all_symbols else 'AND p.symbol=%s'
    rows=cached("""SELECT p.symbol,p.headline,p.publisher,p.url,p.published_at AS rss_published_at,p.source_status,p.discovered_at,s.aliases
        FROM preview_news p JOIN securities s USING(symbol) WHERE s.listed AND p.discovered_at>=now()-interval '7 days'
        AND NOT EXISTS(SELECT 1 FROM news_publications n WHERE n.symbol=p.symbol AND n.article_id=p.article_id)
        """+where+""" ORDER BY p.published_at DESC NULLS LAST LIMIT 1000""",() if all_symbols else (symbol,))
    result=[]; seen=set()
    for row in rows:
        if not relevant(row['headline'],row['aliases']):
            continue
        key=(row['symbol'],normalized(row['headline']))
        if key in seen:
            continue
        seen.add(key)
        result.append({k:v for k,v in row.items() if k!='aliases'})
        if len(result)>=100:
            break
    return result
def classified(all_symbols=False, historical=False):
    hours = recent_limit(now())
    operator = '<' if historical else '>='
    where = '' if all_symbols else ' AND n.symbol=%s'
    args = (hours,) if all_symbols else (hours,symbol)
    return cached("""SELECT n.symbol,n.headline,n.publisher,n.url,n.published_at,n.category,
        n.sentiment,round(n.score::numeric,3) AS score,n.rss_published_at,n.publisher_modified_at,
        n.discovered_at,n.verified_at,n.processed_at,n.available_at,n.timestamp_source,n.silver_projected_at
        FROM classified_news n WHERE n.published_at """+operator+""" now()-(%s*interval '1 hour')"""+where+"""
        ORDER BY n.published_at DESC LIMIT 100""",args)
dashboard_tab, analytics_tab, audit_tab=st.tabs(
    ['Dashboard','Analytics','Audit'],key='navigation',on_change='rerun')
@st.fragment(run_every='1s')
def overview():
    keepalive()
    hours = recent_limit(now())
    quote=query("""WITH selected(symbol) AS (VALUES (%s::text)), market AS (
        SELECT m.price,m.event_time FROM latest_market m JOIN selected USING(symbol)
    ), quote AS (
        SELECT p.price,p.event_time,p.processed FROM (
            SELECT m.price,m.event_time,true AS processed FROM market m
            UNION ALL
            SELECT p.price,p.event_time,false FROM (
                SELECT m.price,m.event_time FROM preview_market_samples m JOIN selected USING(symbol)
                WHERE m.sample_at>=now()-interval '30 seconds' ORDER BY m.sample_at DESC LIMIT 1
            ) p
        ) p ORDER BY (p.processed AND p.event_time>=now()-interval '5 seconds') DESC,
            p.event_time DESC,p.processed DESC LIMIT 1
    )
    SELECT q.*,r.close,p.status,m.price AS processed_price,m.event_time AS processed_time,
           n.headline,n.url,n.published_at,n.sentiment,n.category,n.timestamp_source,n.silver_projected_at,np.status AS news_status
    FROM selected s LEFT JOIN quote q ON true LEFT JOIN market m ON true
    LEFT JOIN reference_prices r USING(symbol)
    LEFT JOIN provider_status p ON p.symbol=s.symbol AND p.kind='stock'
    LEFT JOIN provider_status np ON np.symbol=s.symbol AND np.kind='news'
    LEFT JOIN LATERAL (
        SELECT headline,url,published_at,sentiment,category,timestamp_source,silver_projected_at FROM classified_news
        WHERE symbol=s.symbol AND published_at>=now()-(%s*interval '1 hour') ORDER BY published_at DESC LIMIT 1
    ) n ON true""",(symbol,hours))[0]
    search_mark('processed_price',quote['processed_time'] is not None and (now()-quote['processed_time']).total_seconds()<=30)
    search_mark('committed_news',bool(quote['headline'] and quote['silver_projected_at']))
    close=quote['close']
    market_price=quote['price']
    state='Pending'
    if market_price is not None:
        state=('Processed' if quote['processed'] else 'Producer preview') if (now()-quote['event_time']).total_seconds()<=30 else 'Stale'
    elif quote['status']=='UNAVAILABLE':
        state='Unavailable'
    change = f"{100*(market_price/close-1):+.3f}%" if market_price is not None and close else '—'
    observation = fmt(quote['event_time'])
    processed_label = ''
    if quote['processed_time'] is not None and not quote['processed']:
        processed_label = (f'<p class="observation">Latest processed price: {price(quote["processed_price"])}'
                           f' · {fmt(quote["processed_time"])}</p>')
    news_label = 'Latest classified news'
    if quote['headline']:
        if now()-quote['published_at'] > pd.Timedelta(hours=24):
            news_label += ' · 72-hour market closure fallback'
        headline = escape(quote['headline'])
        url = quote['url'] or ''
        title = (f'<a href="{escape(url)}" target="_blank" rel="noopener noreferrer">{headline}</a>'
                 if url.lower().startswith(('https://', 'http://')) else headline)
        projection = 'Silver committed' if quote['silver_projected_at'] else 'Classified · Silver projection not confirmed'
        article = f'<p>{title}</p><p class="observation">{escape(quote["category"])} · {escape(quote["timestamp_source"])} · {projection} · {escape(quote["sentiment"].title())} · {fmt(quote["published_at"])}</p>'
    elif quote['news_status']=='UNAVAILABLE':
        article = '<p>The news provider is currently unavailable.</p>'
    else:
        article = '<p>No classified articles available for this company yet.</p>'

    # Write the symbol and its values together so a rerun cannot present the
    # preceding company's quote or headline under the newly selected heading.
    name = escape(symbol)
    processed_time = quote['processed_time'].isoformat() if quote['processed_time'] else ''
    market_time = quote['event_time'].isoformat() if quote['event_time'] else ''
    st.html(f"""
        <section class="market-overview" data-symbol="{name}" data-processed-time="{processed_time}" data-market-time="{market_time}">
            <h2>{name} · Market movement</h2>
            <dl>
                <div><dt>Current price</dt><dd data-quote="price">{price(market_price)}</dd></div>
                <div><dt>Previous close</dt><dd>{price(close)}</dd></div>
                <div><dt>Change vs close</dt><dd>{change}</dd></div>
                <div><dt>Price status</dt><dd data-quote="status">{state}</dd></div>
            </dl>
            <p class="observation">Last market observation: {observation}</p>
            {processed_label}
            <h2 class="news-title">{name} · {news_label}</h2>
            {article}
        </section>
    """)

@st.fragment(run_every='1.25s')
def movement():
    samples=frame(query("""SELECT sample_at,event_time,price,true AS processed FROM market_samples
        WHERE symbol=%s AND sample_at>=now()-interval '5 minutes'
        UNION ALL
        SELECT sample_at,event_time,price,false FROM preview_market_samples
        WHERE symbol=%s AND sample_at>=now()-interval '5 minutes'
        ORDER BY sample_at""",(symbol,symbol)))
    search_mark('price_chart',not samples.empty and bool(samples.processed.any()))
    fig=go.Figure()
    for processed,label,color,dash in ((False,'Producer preview','#64748b','dot'),(True,'Processed price','#2563eb','solid')):
        series=samples[samples.processed==processed] if not samples.empty else samples
        fig.add_trace(go.Scatter(x=series.event_time.dt.tz_localize(None) if not series.empty else [],y=series.get('price',[]),name=label,
                                mode='lines+markers',line=dict(color=color,dash=dash),marker=dict(size=3)))
    fig.update_yaxes(tickformat='.4f',title='Price (₹)')
    fig.update_xaxes(title='Observation time (IST)')
    st.plotly_chart(chart_style(fig,250,'selected-movement-'+symbol),width='stretch',key='selected-movement-'+symbol)

@st.fragment(run_every='1.5s')
def provisional_correlation():
    result=provisional_window(symbol,now())
    search_mark('provisional_correlation',bool(result['ticks'] and result['articles'] and result['mean_sentiment'] is not None))
    with st.container():
        st.subheader('Provisional Gold correlation')
        if not result['ticks']:
            st.caption('Waiting for processed stock ticks in the open window.')
        else:
            move=f"{result['return_pct']:+.3f}%" if result['return_pct'] is not None else '—'
            sentiment=result['mean_sentiment']
            context=(f"{result['articles']} classified articles · mean sentiment {sentiment:+.3f}"
                     if sentiment is not None else 'No eligible classified sentiment')
            st.caption(f"{fmt(result['window_start'])} to {fmt(result['window_end'])} · "
                       f"{result['ticks']} processed ticks · return {move} · {context}")
    search_report()

@st.fragment(run_every='3s')
def company_overview():
    status_line()
    rows=cached("""WITH active AS (
        SELECT s.symbol,s.name FROM securities s JOIN subscriptions t USING(symbol)
        WHERE s.listed AND (s.nifty50 OR (t.active AND t.lease_until>now()))
        ORDER BY s.nifty50 DESC,t.requested_at DESC,s.symbol LIMIT """+str(ACTIVE_LIMIT)+""")
        SELECT a.symbol,m.price AS price,
        100*(m.price/nullif(r.close,0)-1) AS day_change_pct,
        g.price_change_pct AS window_change_pct,n.sentiment,n.score,m.event_time AS price_time,
        g.window_end,n.headline,n.url,n.published_at,n.timestamp_source
        FROM active a LEFT JOIN latest_market m USING(symbol)
        LEFT JOIN reference_prices r USING(symbol)
        LEFT JOIN LATERAL(SELECT window_end,100*(close/nullif(open,0)-1) AS price_change_pct
            FROM gold_stock WHERE symbol=a.symbol ORDER BY window_end DESC LIMIT 1)g ON true
        LEFT JOIN LATERAL(SELECT sentiment,score,headline,url,published_at,timestamp_source FROM classified_news
            WHERE symbol=a.symbol AND silver_projected_at IS NOT NULL
            AND published_at>=now()-(%s*interval '1 hour')
            ORDER BY published_at DESC LIMIT 1)n ON true
        ORDER BY a.symbol""",(recent_limit(now()),))
    cols=st.columns(4)
    for col,label,value in zip(cols,('Tracked securities','Positive','Negative','Neutral'),
        (len(rows),sum(r['sentiment']=='positive' for r in rows),sum(r['sentiment']=='negative' for r in rows),sum(r['sentiment']=='neutral' for r in rows))):
        col.metric(label,value)
    st.caption('Latest classified sentiment per security · '+str(sum(r['sentiment'] is None for r in rows))+' awaiting eligible news · Gold windows: 5 min / slide: 1 min / watermark: 10 min')
    left,right=st.columns([7,3],gap='small')
    with left:
        st.subheader('Market overview')
        df=frame(rows)
        if not df.empty:
            df=df[['symbol','price','day_change_pct','window_change_pct','sentiment','score']]
            df.columns=['Ticker','Price (₹)','Day change %','5m Gold change %','Sentiment','FinBERT score']
            def signed(v):
                return 'color:#16805D' if pd.notna(v) and v>0 else 'color:#C44444' if pd.notna(v) and v<0 else ''
            def sentiment_color(v):
                return 'color:#16805D' if v=='positive' else 'color:#C44444' if v=='negative' else 'color:#A47725' if v=='neutral' else ''
            styled=df.style.map(signed,subset=['Day change %','5m Gold change %']).map(sentiment_color,subset=['Sentiment']).format({'Price (₹)':'{:,.2f}','Day change %':'{:+.2f}%','5m Gold change %':'{:+.2f}%','FinBERT score':'{:+.3f}'},na_rep='—')
            st.dataframe(styled,hide_index=True,width='stretch',height=420)
        else: st.info('Waiting for active securities.')
    with right:
        st.subheader('Latest market news')
        news=classified(True)
        news=[n for n in news if n.get('silver_projected_at')]
        render_news(news[:8])
    st.subheader('Movement alerts and related news')
    alerts=cached("""WITH movement AS (
        SELECT symbol,(array_agg(open ORDER BY bar_start))[1] AS first_price,
        (array_agg(close ORDER BY bar_start DESC))[1] AS last_price,max(last_event_time) AS price_time
        FROM market_bars WHERE bar_start>=date_trunc('minute',now())-interval '4 minutes' GROUP BY symbol)
        SELECT m.symbol,round((100*(m.last_price/nullif(m.first_price,0)-1))::numeric,3) AS change_pct,
        m.last_price,m.price_time,n.headline,n.sentiment,n.score,n.url,n.published_at
        FROM movement m LEFT JOIN LATERAL(SELECT headline,sentiment,score,url,published_at
            FROM classified_news WHERE symbol=m.symbol AND silver_projected_at IS NOT NULL
            AND published_at<=m.price_time AND available_at<=m.price_time ORDER BY published_at DESC LIMIT 1)n ON true
        WHERE abs(100*(m.last_price/nullif(m.first_price,0)-1))>=0.1
        ORDER BY abs(100*(m.last_price/nullif(m.first_price,0)-1)) DESC LIMIT 20""")
    if alerts: table(alerts)
    else: st.caption('No observed movement above the 0.1% alert threshold.')
    st.subheader('Recent integrated Gold windows')
    st.caption('5-minute interval · 1-minute slide · 10-minute watermark · finalized event-time results')
    gold=cached("""SELECT symbol,window_start,window_end,close,price_change_pct,news_count,avg_sentiment
        FROM gold_join ORDER BY window_end DESC LIMIT 50""")
    if gold: table(gold)
    else: st.caption('Waiting for finalized matched windows. Missing news is not neutral sentiment.')

def render_news(rows):
    if not rows:
        st.caption('No classified news available yet.')
        return
    parts=[]
    for n in rows:
        headline=escape(str(n.get('headline') or ''))
        url=str(n.get('url') or '')
        if url.startswith(('https://','http://')):
            headline=f'<a href="{escape(url)}" target="_blank" rel="noopener noreferrer">{headline}</a>'
        label=str(n.get('sentiment') or 'Unclassified')
        color={'positive':'#16805D','negative':'#C44444','neutral':'#A47725'}.get(label,'#64748B')
        score=n.get('score')
        score_text=f' | {score:+.3f}' if score is not None else ''
        parts.append(f'<div class="news-row"><small>{escape(str(n.get("symbol") or symbol or ""))} · {escape(str(n.get("publisher") or "RSS"))}</small><div>{headline}</div><span style="color:{color}">● {escape(label.title())}{score_text}</span><small>Published: {fmt(n.get("published_at"))}</small></div>')
    st.html('<div class="news-panel">'+''.join(parts)+'</div>')

@st.fragment(run_every='3s')
def analytics(hours):
    keepalive(); status_line()
    st.subheader(symbol+' · Price and news sentiment')
    stock=frame(cached("""SELECT bar_end,close FROM market_bars WHERE symbol=%s
        AND bar_end>=now()-(%s*interval '1 hour') ORDER BY bar_end LIMIT 20000""",(symbol,hours)))
    live=frame(processed_prices())
    articles=frame(cached("""SELECT n.headline,n.publisher,n.url,n.published_at,n.available_at,n.sentiment,n.score,n.timestamp_source,n.silver_projected_at,
        p.price AS preceding_processed_price,p.event_time AS price_time
        FROM classified_news n LEFT JOIN LATERAL(SELECT price,event_time FROM market_samples
        WHERE symbol=n.symbol AND sample_at BETWEEN date_trunc('second',n.published_at-interval '3 minutes')
            AND n.published_at AND event_time BETWEEN n.published_at-interval '3 minutes' AND n.published_at
        ORDER BY sample_at DESC LIMIT 1)p ON true
        WHERE n.symbol=%s AND n.published_at>=now()-(%s*interval '1 hour')
        ORDER BY n.published_at DESC LIMIT 500""",(symbol,hours)))
    search_mark('price_chart',not live.empty or not stock.empty)
    # Use one price axis. Place each article at publication time with the
    # preceding observed price (never extrapolate or invent a price).
    fig=go.Figure()
    if not stock.empty:
        fig.add_trace(go.Scatter(x=stock.bar_end.dt.tz_localize(None),y=stock.close,
            name='Processed minute close',mode='lines',line=dict(color='#2563eb'),connectgaps=False))
    if not live.empty:
        live=live[live.sample_at>=pd.Timestamp(now())-pd.Timedelta(hours=hours)]
        if not live.empty:
            fig.add_trace(go.Scatter(x=live.event_time.dt.tz_localize(None),y=live.price,
                name='Processed live price',mode='lines',line=dict(color='#2563eb',width=2)))
    if not articles.empty:
        for label,color in [('positive','#16816b'),('negative','#b91c1c'),('neutral','#64748b')]:
            subset=articles[(articles.sentiment==label)&articles.preceding_processed_price.notna()]
            if not subset.empty:
                fig.add_trace(go.Scatter(x=subset.published_at.dt.tz_localize(None),
                    y=subset.preceding_processed_price,mode='markers',name=label.title()+' news',
                    marker=dict(color=color,size=11,line=dict(color='white',width=1)),
                    text=[escape(h) for h in subset.headline],customdata=subset.score,
                    hovertemplate='%{text}<br>Published %{x|%d %b %H:%M:%S} IST<br>Price ₹%{y:.2f}<br>Score %{customdata:.3f}<extra></extra>'))
    fig.update_yaxes(title='Price (₹)')
    fig.update_xaxes(title='Publication / price observation time (IST)')
    chart_col,news_col=st.columns([7,3],gap='small')
    with chart_col:
        if fig.data:
            st.plotly_chart(chart_style(fig,360,symbol+str(hours)),width='stretch',key='price-news')
        else: st.info('No processed price observations in this interval.')
    with news_col:
        st.subheader('Latest news timeline')
        render_news(classified()[:8])
    st.caption('News dots use the last processed price at or before publication (within 3 minutes). Articles without matching prices remain in the table. No separate sentiment axis.')
    st.subheader('Finalized Gold retrospective correlation · 5 min / 1 min slide / 10 min watermark')
    gold=frame(cached("""SELECT s.window_start,s.window_end,s.open,s.high,s.low,s.close,s.tick_count,s.volume,s.volatility,
        j.news_count,j.avg_sentiment,j.positive_count,j.negative_count,j.neutral_count,100*(s.close/nullif(s.open,0)-1) AS price_change_pct
        FROM gold_stock s LEFT JOIN gold_join j ON j.symbol=s.symbol AND j.window_start=s.window_start
            AND j.window_start >= (SELECT started_at FROM news_verification_epoch WHERE singleton)
        WHERE s.symbol=%s AND s.window_end>=now()-(%s*interval '1 hour') ORDER BY s.window_start LIMIT 10000""",(symbol,hours)))
    if not gold.empty:
        fig=go.Figure(go.Scatter(x=gold.window_end.dt.tz_localize(None),y=gold.close,
            name='Gold close',mode='lines+markers',connectgaps=False))
        matched=gold[gold.avg_sentiment.notna()]
        if not matched.empty:
            fig.add_trace(go.Scatter(x=matched.window_end.dt.tz_localize(None),y=matched.close,
                name='Matched Gold sentiment',mode='markers',customdata=matched.avg_sentiment,
                marker=dict(size=10,color=matched.avg_sentiment.map(lambda x:'#16816b' if x>0 else '#b91c1c' if x<0 else '#64748b')),
                hovertemplate='Window close ₹%{y:.2f}<br>Mean sentiment %{customdata:.3f}<extra></extra>'))
        else: st.caption('No qualifying overlapping news windows; missing sentiment is not neutral.')
        fig.update_yaxes(title='Gold close (₹)'); fig.update_xaxes(title='Window end (IST)')
        st.plotly_chart(chart_style(fig,300,'gold-'+symbol+str(hours)),width='stretch',key='gold-chart')
        table(gold.iloc[::-1])
    else: st.info('No finalized Gold windows for this interval. Gold requires event-time watermark progress.')
    if MODE=='sim': st.caption('Simulated price and real news correlation is descriptive, not evidence of market impact.')
    st.subheader('Classified news · sentiment, price and article link')
    if not articles.empty: table(articles)
    else: st.info('No classified news in this period. Historical discovery may precede the current price session.')
    pending=discovery()
    if pending:
        st.subheader('Other discovered articles · not classified'); table(pending)
@st.fragment(run_every='5s')
def audit():
    status_line()
    r=cached('SELECT run_id FROM pipeline_runs ORDER BY started_at DESC LIMIT 1')
    if not r: st.info('No run recorded.'); return
    run=r[0]['run_id']
    sums=cached("""SELECT (SELECT coalesce(sum(tick_count),0) FROM market_bars) AS projected_ticks,
        (SELECT count(*) FROM news) AS classified_total,
        coalesce(sum(input_count) FILTER(WHERE stage='bronze_stock'),0) AS bronze_ticks,
        coalesce(sum(input_count) FILTER(WHERE stage='silver_news'),0) AS news_input,
        count(*) FILTER(WHERE status='FAILED') AS failed FROM batch_audit WHERE run_id=%s""",(run,))[0]
    c=st.columns(5)
    for col,k,label in zip(c,sums,('Stored stock ticks','Stored classified articles','Bronze tick inputs','Silver news inputs','Failed attempts')): col.metric(label,int(sums[k]))
    st.caption('Stored totals span runs. Current-run inputs may include control records and retries. Producer reports summarize reporting intervals.')
    st.subheader('Kafka backlog and processed freshness')
    lag=cached("""SELECT DISTINCT ON (stage) stage,(details->>'kafka_backlog')::bigint AS backlog,completed_at
        FROM batch_audit WHERE run_id=%s AND stage IN ('bronze_stock','bronze_news')
        AND details->>'kafka_backlog' IS NOT NULL ORDER BY stage,audit_id DESC""",(run,))
    if lag: table(lag)
    else: st.caption('Waiting for broker offsets from Spark.')
    freshness=cached('SELECT max(event_time) AS price_event_time,max(processed_at) AS processed_at FROM latest_market')[0]
    st.caption('Latest processed market event: '+fmt(freshness['price_event_time'])+
               ' · PostgreSQL write: '+fmt(freshness['processed_at']))
    st.subheader('Streaming performance · current run')
    table(cached("""SELECT stage,count(*) AS batches,round(avg(duration_ms)::numeric,1) AS mean_ms,
        round(percentile_cont(.95) WITHIN GROUP (ORDER BY duration_ms)::numeric,1) AS p95_ms,
        round(max(duration_ms)::numeric,1) AS max_ms,count(*) FILTER(WHERE input_count>0 AND duration_ms>=2000
        AND stage IN ('silver_stock','silver_news','silver_news_trigger')) AS silver_over_2s,
        sum(input_count) AS input_records,sum(output_count) AS output_records
        FROM batch_audit WHERE run_id=%s AND stage NOT LIKE 'producer_%%' GROUP BY stage ORDER BY stage""",(run,)))
    st.subheader('Gold projection row counts')
    table(cached("""SELECT (SELECT count(*) FROM gold_stock) AS stock_windows,
        (SELECT count(*) FROM classified_news) AS classified_articles,
        (SELECT count(*) FROM gold_join) AS integrated_windows,
        (SELECT count(*) FROM alerts) AS preliminary_news_alerts"""))
    st.subheader('Pipeline attempts · current run')
    table(cached("""SELECT audit_id,run_id,query_id,batch_id,stage,status,input_count,output_count,exact_duplicates,
        semantic_duplicates,rejected_count,late_records,watermark_dropped,started_at,completed_at,duration_ms,details
        FROM batch_audit WHERE run_id=%s ORDER BY audit_id DESC LIMIT 300""",(run,)))
try:
    if dashboard_tab.open:
        with dashboard_tab:
            company_overview()
    elif analytics_tab.open:
        with analytics_tab:
            if choose_company():
                hours=st.radio('Time range',[0.25,0.5,1,24,168],format_func=lambda h:{.25:'15M',.5:'30M',1:'1H',24:'1D',168:'1W'}[h],horizontal=True,index=3)
                overview()
                analytics(hours)
                provisional_correlation()
            else:
                st.info('Select a listed company to view its price, news and Gold correlation.')
    elif audit_tab.open:
        with audit_tab: audit()
except Exception as exc:
    st.error('Data query failed: '+type(exc).__name__+' — see server logs')
    import logging
    logging.exception('Dashboard data query')
