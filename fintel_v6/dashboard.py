"""Market-first Streamlit presentation, rebuilt from the supplied HTML artifact."""
import sys,time
from html import escape
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from fintel_v6.common.db import query
from fintel_v6.common.nse import subscribe,renew
from fintel_v6.common.publisher import recent_limit
from fintel_v6.gold.provisional import current as provisional_window
from fintel_v6.common.settings import MODE,IST,now,ACTIVE_LIMIT
from fintel_v6.audit.log import record

st.set_page_config(page_title='FinTel | Market Intelligence',layout='wide')
st.html("""<style>
.stApp{background:#F5F7FA;color:#17263B;font-family:"Segoe UI",Arial,sans-serif}
.block-container{padding:1.25rem 2rem;max-width:1750px}
[data-testid="stVerticalBlock"]{gap:.55rem}
[data-testid="stHeader"]{background:transparent}
.fa{color:#17263B;font-family:"Segoe UI",Arial,sans-serif;font-size:14px}
.fa .hd{display:flex;justify-content:space-between;align-items:center;border-bottom:1px solid #DCE2E9;padding-bottom:8px}
.fa .logo{font-size:25px;font-weight:500;color:#163659}
.fa .sub{font-size:14px;color:#64748B;margin-left:10px}
.fa .card{background:#fff;border:1px solid #DCE2E9;border-radius:5px;padding:10px 12px;min-width:0}
.fa .m,.fa .cap{font-size:12px;color:#64748B}
.fa .v{font-size:24px;font-weight:500;color:#17263B}
.fa .g4{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:8px;margin:8px 0}
.fa .g2{display:grid;grid-template-columns:minmax(0,7fr) minmax(0,3fr);gap:8px;margin:8px 0}
.fa .g2equal{grid-template-columns:repeat(2,minmax(0,1fr))}
.fa table{width:100%;border-collapse:collapse;font-size:13px}
.fa th{background:#F1F4F8;text-align:left;font-weight:500;color:#64748B;padding:7px 8px;border-bottom:1px solid #DCE2E9;position:sticky;top:0}
.fa td{padding:7px 8px;border-bottom:1px solid #EEF2F6;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;max-width:260px}
.fa .scroll{overflow:auto;max-height:420px;min-width:0}.fa .g2>.card{min-width:0;overflow:hidden}
.fa .pos{color:#16805D}.fa .neg{color:#C44444}.fa .neu{color:#A47725}
.fa .nr{padding:8px 0;border-bottom:1px solid #E4E9EF}.fa .nr:last-child{border:none}
.fa .nh{font-size:14px;font-weight:500;line-height:1.4;margin:3px 0}
.fa .ttl{font-size:15px;font-weight:600;margin-bottom:7px}
.fa a{color:#235C96;text-decoration:none}.fa a:hover{text-decoration:underline}
.fa .cap{margin:5px 0}.fa .status{display:flex;justify-content:space-between}
[data-baseweb="tab-list"]{gap:6px}
[data-baseweb="tab"]{border:1px solid #DCE2E9;border-radius:14px;background:#fff;padding:4px 14px}
[data-baseweb="tab"][aria-selected="true"]{background:#235C96;color:white}
@media(max-width:850px){.fa .g2{grid-template-columns:1fr}.fa .g4{grid-template-columns:repeat(2,minmax(0,1fr))}}
</style>""")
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
    fig.update_layout(height=h,template='plotly_white',uirevision=key,margin=dict(l=12,r=12,t=15,b=20),hovermode='closest',hoverdistance=12,hoverlabel=dict(font_size=11,align='left'))
    return fig

symbol=None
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
        st.caption('Awaiting '+', '.join(p.replace('_',' ') for p in pending))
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

def h(v):
    return escape(str(v)) if v is not None else '—'
def number(v,kind=''):
    if v is None or pd.isna(v): return '—'
    if kind=='pct': return f'{v:+.2f}%'
    if kind=='score': return f'{v:+.3f}'
    if kind=='price': return f'{v:,.2f}'
    return f'{v:,}' if isinstance(v,int) else str(v)
def signed(v):
    return 'pos' if v is not None and v>0 else 'neg' if v is not None and v<0 else 'neu'
def sentiment(v):
    return {'positive':'pos','negative':'neg','neutral':'neu'}.get(v,'')
def link(row):
    url=str(row.get('url') or '')
    title=h(row.get('headline'))
    return f'<a href="{escape(url,quote=True)}" target="_blank" rel="noopener noreferrer">{title}</a>' if url.startswith(('https://','http://')) else title
def html(content):
    st.html('<div class="fa">'+content+'</div>')
def cards(items,equal=False):
    return '<div class="g4'+(' g2equal' if equal else '')+'">'+''.join(f'<div class="card"><div class="m">{h(label)}</div><div class="v {color}">{h(value)}</div></div>' for label,value,color in items)+'</div>'
def gridtable(title,headers,rows,height=420):
    head=''.join('<th>'+h(x)+'</th>' for x in headers)
    body=''.join('<tr>'+''.join(f'<td class="{color}">{value}</td>' for value,color in row)+'</tr>' for row in rows)
    if not body: body=f'<tr><td colspan="{len(headers)}">No records available yet.</td></tr>'
    return f'<div class="card"><div class="ttl">{h(title)}</div><div class="scroll" style="max-height:{height}px"><table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div></div>'
def cell(v): return (h(v),'')
def num(v,kind=''): return (h(number(v,kind)),signed(v) if kind=='pct' and v is not None else '')
def news_panel(rows,title='Latest market news'):
    body=''
    for n in rows:
        label=n.get('sentiment')
        body+=f'<div class="nr"><div class="m">{h(n.get("symbol"))} · {h(n.get("publisher"))} · {h(n.get("timestamp_source"))}</div><div class="nh">{link(n)}</div><div class="{sentiment(label)}">● {h(label.title() if label else None)} | {number(n.get("score"),"score")}</div><div class="m">Published: {fmt(n.get("published_at"))} · Available: {fmt(n.get("available_at"))}</div></div>'
    return '<div class="card"><div class="ttl">'+h(title)+'</div><div class="scroll">'+(body or 'No classified news available yet.')+'</div></div>'
def status():
    return '<div class="status cap"><span class="pos">'+('● AUTO-REFRESH ON' if refresh else 'AUTO-REFRESH OFF')+'</span><span>Dashboard refreshed: '+fmt(now())+'</span></div>'
def gold_rows(sym=None):
    where='WHERE symbol=%s' if sym else ''
    return cached("""SELECT symbol,window_start,window_end,close,price_change_pct,avg_sentiment,news_count
        FROM gold_join """+where+""" ORDER BY window_end DESC LIMIT 50""",(sym,) if sym else ())
def alert_label(row):
    score=row.get('avg_sentiment'); move=row.get('price_change_pct')
    if score is None or move is None: return '—'
    if score<=-.6 and move<0: return 'NEG_SENT'
    if score*move<0 and abs(score)>=.5 and abs(move)>=.05: return 'DIVERGENCE'
    return '—'
def gold_table(rows):
    return gridtable('Recent integrated Gold windows · 5m / 1m slide',
        ['Ticker','Window end','Price (₹)','Chg %','Matched sentiment','Gold score','Alert'],
        [[cell(r['symbol']),cell(fmt(r['window_end'])),num(r['close'],'price'),num(r['price_change_pct'],'pct'),
          cell('Positive' if r['avg_sentiment']>0 else 'Negative' if r['avg_sentiment']<0 else 'Neutral') if r['avg_sentiment'] is not None else cell(None),
          num(r['avg_sentiment'],'score'),cell(alert_label(r))] for r in rows],260)
def latest_news(sym=None):
    return cached("""SELECT symbol,headline,publisher,url,published_at,available_at,sentiment,score,timestamp_source,silver_projected_at
        FROM classified_news WHERE silver_projected_at IS NOT NULL AND published_at>=now()-(%s*interval '1 hour')"""+
        (' AND symbol=%s' if sym else '')+' ORDER BY published_at DESC LIMIT 20',
        (720,sym) if sym else (recent_limit(now()),))
def market():
    rows=cached("""WITH active AS (SELECT s.symbol FROM securities s JOIN subscriptions t USING(symbol)
      WHERE s.listed AND (s.nifty50 OR (t.active AND t.lease_until>now()))
      ORDER BY s.nifty50 DESC,t.requested_at DESC,s.symbol LIMIT """+str(ACTIVE_LIMIT)+""")
      SELECT a.symbol,m.price,100*(m.price/nullif(r.close,0)-1) AS day_pct,
      g.win_pct,n.sentiment,n.score,m.event_time
      FROM active a LEFT JOIN latest_market m USING(symbol) LEFT JOIN reference_prices r USING(symbol)
      LEFT JOIN LATERAL(SELECT 100*(close/nullif(open,0)-1) AS win_pct FROM gold_stock
        WHERE symbol=a.symbol ORDER BY window_end DESC LIMIT 1)g ON true
      LEFT JOIN LATERAL(SELECT sentiment,score FROM classified_news WHERE symbol=a.symbol
        AND silver_projected_at IS NOT NULL AND published_at>=now()-(%s*interval '1 hour')
        ORDER BY published_at DESC LIMIT 1)n ON true ORDER BY a.symbol""",(recent_limit(now()),))
    news=latest_news()
    overview=gridtable('Market overview',['Ticker','Price (₹)','Sentiment','Score'],
        [[cell(r['symbol']),num(r['price'],'price'),
          (h(r['sentiment'].title() if r['sentiment'] else None),sentiment(r['sentiment'])),num(r['score'],'score')] for r in rows])
    alerts=cached("""WITH movement AS (
        SELECT symbol,(array_agg(open ORDER BY bar_start))[1] AS first_price,
        (array_agg(close ORDER BY bar_start DESC))[1] AS last_price,max(last_event_time) AS price_time
        FROM market_bars WHERE bar_start>=date_trunc('minute',now())-interval '4 minutes' GROUP BY symbol)
        SELECT m.symbol,100*(m.last_price/nullif(m.first_price,0)-1) AS change_pct,m.last_price,m.price_time,
        n.headline,n.url,n.sentiment,n.published_at FROM movement m
        LEFT JOIN LATERAL(SELECT headline,url,sentiment,published_at FROM classified_news
            WHERE symbol=m.symbol AND silver_projected_at IS NOT NULL
            AND published_at<=m.price_time AND available_at<=m.price_time ORDER BY published_at DESC LIMIT 1)n ON true
        WHERE abs(100*(m.last_price/nullif(m.first_price,0)-1))>=0.1
        ORDER BY abs(100*(m.last_price/nullif(m.first_price,0)-1)) DESC LIMIT 20""")
    alert_table=gridtable('Movement alerts · provisional, ≥0.1%',['Ticker','Move %','Price','Related news','Sentiment'],
        [[cell(r['symbol']),num(r['change_pct'],'pct'),num(r['last_price'],'price'),(link(r),''),cell(r['sentiment'])] for r in alerts],220)
    html(status()+cards([('Tracked securities',len(rows),''),('Positive sentiment',sum(r['sentiment']=='positive' for r in rows),'pos'),
       ('Negative sentiment',sum(r['sentiment']=='negative' for r in rows),'neg'),('Neutral sentiment',sum(r['sentiment']=='neutral' for r in rows),'neu')])+

       '<div class="g2">'+overview+news_panel(news)+'</div>'+alert_table)
def analytics(hours):
    keepalive()
    latest=cached("""SELECT m.price,m.event_time,m.processed_at,g.window_end,g.close,g.win_pct
        FROM (SELECT %s::text AS symbol) s LEFT JOIN latest_market m USING(symbol)
        LEFT JOIN LATERAL(SELECT window_end,close,100*(close/nullif(open,0)-1) AS win_pct FROM gold_stock
        WHERE symbol=s.symbol ORDER BY window_end DESC LIMIT 1)g ON true""",(symbol,))[0]
    news=latest_news(symbol)
    article=news[0] if news else {}
    search_mark('processed_price',latest['event_time'] is not None and (now()-latest['event_time']).total_seconds()<=30)
    search_mark('committed_news',bool(news))
    html(status()+cards([('Latest processed price',('₹'+number(latest['price'],'price')) if latest['price'] is not None else '—',''),
       ('5m window change',number(latest['win_pct'],'pct'),signed(latest['win_pct'])),
       ('Latest news sentiment',str(article.get('sentiment') or '—').title(),sentiment(article.get('sentiment'))),
       ('FinBERT score',number(article.get('score'),'score'),'')])+
       '<div class="cap">Window end: '+fmt(latest['window_end'])+' · Latest processed price: '+number(latest['price'],'price')+' · Observation: '+fmt(latest['event_time'])+' · Price projection: '+fmt(latest['processed_at'])+'</div>')
    # Load retained history independently of the initial viewport.
    stock=frame(cached("""SELECT window_end AS event_time,close AS price FROM gold_stock
      WHERE symbol=%s AND window_end>=now()-interval '30 days' ORDER BY window_end DESC LIMIT 43200""",(symbol,)))
    live=frame(cached("""SELECT last_event_time AS event_time,close AS price FROM market_bars
      WHERE symbol=%s AND last_event_time>=now()-interval '30 days' ORDER BY last_event_time DESC LIMIT 43200""",(symbol,)))
    articles=cached("""SELECT n.headline,n.url,n.sentiment,n.score,n.published_at,n.available_at,n.timestamp_source,
      n.silver_projected_at,
      p.price AS ref_price,p.event_time AS ref_time,
      100*(p5.price/nullif(p.price,0)-1) AS ret5,100*(p15.price/nullif(p.price,0)-1) AS ret15
      FROM classified_news n
      LEFT JOIN LATERAL(SELECT price,event_time FROM market_samples WHERE symbol=n.symbol
          AND sample_at BETWEEN date_trunc('second',n.published_at-interval '3 minutes') AND n.published_at
          AND event_time BETWEEN n.published_at-interval '3 minutes' AND n.published_at ORDER BY sample_at DESC LIMIT 1)p ON true
      LEFT JOIN LATERAL(SELECT price FROM market_samples WHERE symbol=n.symbol
          AND sample_at BETWEEN date_trunc('second',n.published_at+interval '5 minutes') AND n.published_at+interval '5 minutes 10 seconds'
          AND event_time BETWEEN n.published_at+interval '5 minutes' AND n.published_at+interval '5 minutes 10 seconds' ORDER BY sample_at LIMIT 1)p5 ON true
      LEFT JOIN LATERAL(SELECT price FROM market_samples WHERE symbol=n.symbol
          AND sample_at BETWEEN date_trunc('second',n.published_at+interval '15 minutes') AND n.published_at+interval '15 minutes 10 seconds'
          AND event_time BETWEEN n.published_at+interval '15 minutes' AND n.published_at+interval '15 minutes 10 seconds' ORDER BY sample_at LIMIT 1)p15 ON true
      WHERE n.symbol=%s AND n.silver_projected_at IS NOT NULL
      AND (n.published_at>=now()-interval '30 days' OR n.available_at>=now()-interval '30 days')
      ORDER BY n.available_at DESC LIMIT 1000""",(symbol,))
    # Finalized Gold closes, recent processed minute closes, then the latest
    # committed Silver samples. No producer preview or fabricated prices.
    samples=frame(query("""SELECT event_time,price FROM (
        SELECT event_time,price FROM market_samples WHERE symbol=%s
        AND sample_at>=now()-interval '15 minutes' ORDER BY sample_at DESC LIMIT 900
        ) q ORDER BY event_time""",(symbol,)))
    provisional_series=live if stock.empty else live[live.event_time>stock.event_time.max()] if not live.empty else live
    series=pd.concat([stock,provisional_series],ignore_index=True)
    if not samples.empty:
        tail=samples if series.empty else samples[samples.event_time>series.event_time.max()]
        series=pd.concat([series,tail],ignore_index=True)
    if not series.empty:
        series=series.dropna(subset=['event_time','price']).sort_values('event_time')
        cutoff=series.event_time.max()-pd.Timedelta(hours=hours)
        series=series[series.event_time>=cutoff]
    fig=go.Figure()
    if not series.empty:
        series=series.dropna(subset=['event_time','price']).drop_duplicates('event_time',keep='last').sort_values('event_time')
        x=[];y=[];prior=None
        for row in series.itertuples():
            at=row.event_time
            if prior is not None and (at-prior).total_seconds()>120: x.append(None);y.append(None)
            x.append(at.tz_localize(None));y.append(row.price);prior=at
        fig.add_trace(go.Scatter(x=x,y=y,mode='lines',name='Processed price',line=dict(color='#235C96',width=2,shape='linear'),connectgaps=False))
    # Publication and processing are separate real timestamps.
    event_mode=st.segmented_control('News event time',['Published','Processed'],default='Processed',key='event_time_mode')
    event_mode=event_mode or 'Processed'
    event_field='published_at' if event_mode=='Published' else 'silver_projected_at'
    for r in articles:
        r['marker_price']=None
        at=pd.Timestamp(r[event_field])
        if not series.empty and series.event_time.min()<=at<=series.event_time.max():
            before=series[series.event_time<=at]
            after=series[series.event_time>=at]
            if not before.empty and not after.empty:
                l=before.iloc[-1]; u=after.iloc[0]
                span=(u.event_time-l.event_time).total_seconds()
                if span<=120:
                    fraction=(at-l.event_time).total_seconds()/span if span else 0
                    # Visual interpolation on the displayed line, not a measured trade price.
                    r['marker_price']=float(l.price)+(float(u.price)-float(l.price))*fraction
    # Combine events in the same displayed second without shifting their times.
    groups={}
    for r in articles:
        if r['marker_price'] is not None:
            stamp=pd.Timestamp(r[event_field])
            groups.setdefault(stamp.floor('s'),[]).append(r)
    markers=[]
    for rows in groups.values():
        rows.sort(key=lambda r:r[event_field])
        first=rows[0]
        labels={r['sentiment'] for r in rows}
        label=next(iter(labels)) if len(labels)==1 else 'mixed'
        lines=[]
        for row in rows[:3]:
            headline=str(row['headline'] or '')
            headline=headline[:85]+('…' if len(headline)>85 else '')
            lines.append(h(headline)+'<br>'+h(str(row['sentiment']).title())+
                ' · '+number(row['score'],'score')+' · '+fmt(row[event_field]))
        if len(rows)>3:
            lines.append('+'+str(len(rows)-3)+' more · see news timeline')
        markers.append(dict(at=first[event_field].astimezone(IST).replace(tzinfo=None),
            price=first['marker_price'],label=label,count=len(rows),
            tip='<br><br>'.join(lines)))
    for label,color in [('positive','#16805D'),('negative','#C44444'),('neutral','#A47725'),('mixed','#64748B')]:
        matches=[m for m in markers if m['label']==label]
        if label=='mixed' and not matches: continue
        fig.add_trace(go.Scatter(x=[m['at'] for m in matches],
            y=[m['price'] for m in matches],mode='markers+text',name=label.title(),
            marker=dict(color=color,size=[18 if m['count']>1 else 10 for m in matches],
                line=dict(color='white',width=1.5)),
            text=[str(m['count']) if m['count']>1 else '' for m in matches],
            textposition='middle center',textfont=dict(color='white',size=10),
            customdata=[m['tip'] for m in matches],
            hovertemplate='%{customdata}<extra></extra>'))
    if not series.empty:
        end=series.event_time.max().tz_localize(None)
        start=series.event_time.min().tz_localize(None)
        pad=max(pd.Timedelta(seconds=2),(end-start)*.015)
        # Fit actual observations rather than an empty calendar interval.
        fig.update_xaxes(range=[start-pad,end+pad],rangeslider=dict(visible=False),
                         uirevision=end.isoformat())
        fig.update_yaxes(autorange=True,uirevision=end.isoformat())
    fig.update_layout(dragmode='zoom',legend=dict(orientation='h',y=1.08,x=0))
    left,right=st.columns([7,3],gap='small')
    with left:
        with st.container(border=True):
            st.markdown('**'+symbol+' · Stock price and news events**')
            fig.update_yaxes(title='Price (₹)');fig.update_xaxes(title='Time (IST)')
            if not series.empty: st.plotly_chart(chart_style(fig,340,symbol+str(hours)+event_mode),width='stretch',key='price-news',config={'scrollZoom':False,'displaylogo':False})
            else: st.caption('Waiting for processed stock observations.')
            st.caption('Gold: 5m / 1m slide / 10m watermark · Recent processed prices are provisional')
            if not series.empty: st.caption('Latest observation: '+fmt(series.event_time.max()))
            st.caption(str(sum(r['marker_price'] is not None for r in articles))+' matched news events in selected range')
    with right:
        html(news_panel(news,'Latest news timeline'))
        if not news:
            provider=cached("SELECT status,detail,updated_at FROM provider_status WHERE symbol=%s AND kind='news'",(symbol,))
            if provider:
                st.caption('News provider: '+str(provider[0]['status'])+' · '+str(provider[0]['detail']))
            else:
                st.caption('News request pending')
    search_mark('price_chart',not series.empty or not provisional_series.empty)
    provisional=provisional_window(symbol,now())
    search_mark('provisional_correlation',bool(provisional['ticks'] and provisional['articles'] and provisional['mean_sentiment'] is not None))
    html(gridtable('News and observed price reaction',['News headline','Sentiment','Score','Ref price','5m ret %','15m ret %','Published (IST)'],
        [[(link(r),''),(h(r['sentiment']),sentiment(r['sentiment'])),num(r['score'],'score'),num(r['ref_price'],'price'),
          num(r['ret5'],'pct'),num(r['ret15'],'pct'),cell(fmt(r['published_at']))] for r in articles if r['published_at']>=now()-pd.Timedelta(hours=hours) or r['silver_projected_at']>=now()-pd.Timedelta(hours=hours)],300)+
        
        
        '<div class="cap">Open window: '+fmt(provisional['window_start'])+' – '+fmt(provisional['window_end'])+
        ' · Processed ticks: '+h(provisional['ticks'])+' · Return: '+number(provisional['return_pct'],'pct')+
        ' · Mean sentiment: '+number(provisional['mean_sentiment'],'score')+'</div>')
    search_report()
def audit():
    totals=cached("""SELECT (SELECT count(DISTINCT symbol) FROM latest_market) AS tickers,
        (SELECT count(DISTINCT article_id) FROM classified_news WHERE silver_projected_at IS NOT NULL) AS articles,
        (SELECT count(*) FROM batch_audit) AS batches,(SELECT count(*) FROM alerts) AS alerts,
        (SELECT count(*) FROM gold_stock) AS stock_windows,(SELECT count(*) FROM gold_join) AS integrated""")[0]
    run=cached('SELECT run_id,status FROM pipeline_runs ORDER BY started_at DESC LIMIT 1')
    rid=run[0]['run_id'] if run else ''
    inputs=cached("""SELECT coalesce(sum(input_count) FILTER(WHERE stage='bronze_stock'),0) AS ticks,
        coalesce(sum(input_count) FILTER(WHERE stage='bronze_news'),0) AS news FROM batch_audit WHERE run_id=%s""",(rid,))[0]
    stages=cached("""SELECT stage,count(*) AS batches,sum(input_count) AS inputs,sum(output_count) AS outputs,
        count(*) FILTER(WHERE status='FAILED') AS failures,
        round((percentile_cont(.95) WITHIN GROUP(ORDER BY duration_ms)/1000)::numeric,3) AS p95_s,
        round((max(duration_ms)/1000)::numeric,3) AS max_s,
        count(*) FILTER(WHERE input_count>0 AND duration_ms>=2000) AS over2
        FROM batch_audit WHERE run_id=%s GROUP BY stage ORDER BY stage""",(rid,))
    by_stage={r['stage']:r for r in stages}
    gold_summary=[]
    for stage in ('gold_stock','gold_news','gold_join'):
        r=by_stage.get(stage)
        if r:
            gold_summary.append([cell(stage),cell('FAILURES' if r['failures'] else 'SUCCESS'),cell(r['batches']),cell(r['inputs']),cell(r['p95_s'])])
        else:
            gold_summary.append([cell(stage),cell('No batch recorded'),cell(0),cell(None),cell(None)])
    html(status()+cards([('Tickers processed',totals['tickers'],''),('Distinct news articles',totals['articles'],''),
        ('Audit batches',totals['batches'],''),('Alerts generated',totals['alerts'],'')])+
        cards([('Reported tick inputs',inputs['ticks'],''),('Reported news inputs',inputs['news'],'')],True)+
        gridtable('Gold processing summary · current run',['Job name','Status','Batches','Input rows','P95 (s)'],gold_summary,180)+
        gridtable('PostgreSQL Gold table counts',['Gold table','Total rows'],[[cell(k),cell(totals[v])] for k,v in
        [('stock_windows','stock_windows'),('classified_news distinct articles','articles'),('integrated','integrated'),('alerts','alerts'),('audit','batches')]],220)+
        gridtable('Layer processing latency · current run',['Stage','Batches','P95 (s)','Max (s)','≥2s','Failures'],
        [[cell(r['stage']),cell(r['batches']),cell(r['p95_s']),cell(r['max_s']),cell(r['over2']),cell(r['failures'])] for r in stages],360))
    with st.expander('Detailed batch audit'):
        table(cached("""SELECT audit_id,run_id,query_id,batch_id,stage,status,input_count,output_count,late_records,
          started_at,completed_at,duration_ms,details FROM batch_audit WHERE run_id=%s ORDER BY audit_id DESC LIMIT 200""",(rid,)))

html('<div class="hd"><div><span class="logo">FinTel</span><span class="sub">Market Intelligence</span></div><div class="m">GOLD V6 | NSE · <strong class="'+('neu' if MODE=='sim' else 'pos')+'">● '+('SIMULATED MARKET' if MODE=='sim' else 'LIVE MARKET')+'</strong> · IST</div></div>')
nav,control=st.columns([7,3])
with nav:
    page=st.segmented_control('Navigation',['Dashboard','Analytics','Audit'],default='Dashboard',label_visibility='collapsed')
with control:
    refresh=st.toggle('Auto-refresh',value=True)
interval='1s' if refresh else None
if page=='Analytics':
    left,right=st.columns([4,6])
    with left:
        q=st.text_input('Company search',placeholder='Search any NSE ticker or name')
        matches=registry(q) if q.strip() else cached('SELECT symbol,name FROM securities WHERE listed AND nifty50 ORDER BY symbol')
        options={r['symbol']:r['symbol']+' · '+r['name'] for r in matches}
        exact=q.strip().upper()
        if exact in options: selected=exact
        else: selected=st.selectbox('Company',list(options),format_func=options.get,index=None,key='company_'+q)
        if selected:
            symbol=selected
            if st.session_state.get('activated')!=symbol:
                started,perf=now(),time.perf_counter()
                subscribe(symbol)
                st.session_state.activated=symbol
                st.session_state.search_measure=dict(symbol=symbol,started=started,perf=perf,marks={},reported=False)
                st.session_state.last_renew=time.monotonic()
    with right:
        choice=st.segmented_control('Range',['15M','30M','1H','1D','1W'],default='1D')
    if symbol:
        @st.fragment(run_every=interval)
        def analytics_panel():
            analytics({'15M':.25,'30M':.5,'1H':1,'1D':24,'1W':168}.get(choice,24))
        analytics_panel()
    else: st.caption('Select a company to see its analytics.')
elif page=='Audit':
    @st.fragment(run_every='5s' if refresh else None)
    def audit_panel(): audit()
    audit_panel()
else:
    @st.fragment(run_every=interval)
    def market_panel(): market()
    market_panel()

