import pandas as pd
import plotly.graph_objects as go

POLLUTANTS = {'co':'CO','no2':'NO₂','nox':'NOx','benzeno':'Benzeno'}
FULL_NAMES = {'co_medio':'CO — Monóxido de carbono','no2_medio':'NO₂ — Dióxido de nitrogênio','nox_medio':'NOx — Óxidos de nitrogênio'}
LABELS = {'dia':'Data','timestamp':'Data e hora','total_medicoes':'Medições','co_medio':'CO médio','co_maximo':'CO máximo','no2_medio':'NO₂ médio','nox_medio':'NOx médio','temperatura_media':'Temperatura média (°C)','temperatura_maxima':'Temperatura máxima (°C)','temperatura_minima':'Temperatura mínima (°C)','umidade_media':'Umidade relativa média (%)','poluente':'Poluente','valor':'Concentração','limite':'Limite P95','alerta':'Alerta','excesso_pct':'Excesso (%)'}
COLORS=['#60A5FA','#34D399','#F59E0B','#C084FC']

def fmt(n, decimals=0):
    if pd.isna(n): return '—'
    return f'{n:,.{decimals}f}'.translate(str.maketrans({',':'.','.':','}))

def filter_dates(df, field, start, end):
    if df.empty: return df.copy()
    return df.loc[(df[field]>=pd.Timestamp(start)) & (df[field]<pd.Timestamp(end)+pd.Timedelta(days=1))].copy()

def daily_grid(df, start, end):
    idx=pd.date_range(start,end,freq='D',name='dia')
    return df.set_index('dia').reindex(idx).reset_index()

def coverage(df,start,end):
    days=(pd.Timestamp(end)-pd.Timestamp(start)).days+1
    present=df['dia'].nunique() if 'dia' in df else 0
    return present,days-present,100*present/days

def enrich_alerts(df):
    df=df.copy()
    if not df.empty:
        df['timestamp']=pd.to_datetime(df['timestamp'])
        df['excesso_pct']=(df['valor']/df['limite'].where(df['limite']>0)-1)*100
    return df

def display_table(df):
    df=df.copy()
    if 'poluente' in df: df['poluente']=df['poluente'].map(lambda x:POLLUTANTS.get(x,x))
    for c in ['dia','timestamp']:
        if c in df:
            df[c]=pd.to_datetime(df[c]).dt.strftime('%d/%m/%Y' if c=='dia' else '%d/%m/%Y %H:%M:%S')
    return df.rename(columns=LABELS)

def search_rows(df, query):
    # Busca literal, sem expressões regulares; aceita datas ISO e brasileiras.
    q=query.strip().casefold()
    if not q or df.empty: return df
    mask=pd.Series(False,index=df.index)
    for c in df:
        s=df[c].astype('string').fillna('').str.casefold()
        mask |= s.str.contains(q,regex=False)
        if c in ('Data','Data e hora'):
            dates=pd.to_datetime(s,format='%d/%m/%Y' if c=='Data' else '%d/%m/%Y %H:%M:%S',errors='coerce')
            mask |= dates.dt.strftime('%Y-%m-%d %H:%M:%S').fillna('').str.contains(q,regex=False)
        if pd.api.types.is_numeric_dtype(df[c]):
            mask |= s.str.replace('.',',',regex=False).str.contains(q,regex=False)
            rounded=df[c].map(lambda x: f'{x:.2f}' if pd.notna(x) else '')
            mask |= rounded.str.contains(q,regex=False) | rounded.str.replace('.',',',regex=False).str.contains(q,regex=False)
    return df.loc[mask]

def style(fig,height=340):
    fig.update_layout(template='plotly_dark',height=height,paper_bgcolor='#171717',plot_bgcolor='#171717',font=dict(color='#E5E5E5',size=13),margin=dict(l=45,r=25,t=35,b=45),colorway=COLORS,legend=dict(orientation='h',y=1.12),hoverlabel=dict(bgcolor='#292929'),dragmode='pan')
    fig.update_xaxes(gridcolor='#303030',zerolinecolor='#444444')
    fig.update_yaxes(gridcolor='#303030',zerolinecolor='#444444')
    return fig

def timeline(df, columns, start, end, ylabel, moving=False, window=None):
    g=daily_grid(df,start,end)
    fig=go.Figure()
    for i,c in enumerate(columns):
        fig.add_trace(go.Scatter(x=g.dia,y=g[c],name=LABELS.get(c,c),mode='lines',connectgaps=False,line=dict(color=COLORS[i%len(COLORS)],width=2),hovertemplate='%{x|%d/%m/%Y}<br>%{y:.2f}<extra>%{fullData.name}</extra>'))
    if moving:
        for i,n in enumerate([7,30]):
            series=g[columns[0]].rolling(n,min_periods=n).mean()
            fig.add_trace(go.Scatter(x=g.dia,y=series,mode='lines',name=f'Média móvel {n} dias',connectgaps=False,line=dict(color=COLORS[i+1],dash='dot',width=2)))
    style(fig,400)
    fig.update_xaxes(title=None,tickformat='%d/%m/%Y',rangeslider=dict(visible=True,thickness=.13,bgcolor='#242424'),range=[pd.Timestamp(window[0]),pd.Timestamp(window[1])+pd.Timedelta(hours=23,minutes=59)] if window else None)
    fig.update_yaxes(title=ylabel,fixedrange=True)
    fig.update_layout(hovermode='x unified')
    return fig
