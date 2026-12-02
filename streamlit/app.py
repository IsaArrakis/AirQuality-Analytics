import os
from datetime import timedelta
from urllib.parse import quote

import pandas as pd
import plotly.graph_objects as go
import requests
import streamlit as st
import pagina_lakehouse
from pymongo import MongoClient
from pymongo.errors import PyMongoError
from analytics import (POLLUTANTS, FULL_NAMES, LABELS, COLORS, fmt, filter_dates, daily_grid,
                       coverage, enrich_alerts, display_table, search_rows, style, timeline)

st.set_page_config(page_title='AirQuality Analytics', page_icon='🌐', layout='wide')
st.markdown('''<style>
.stApp {background:#090909;color:#F5F5F5;}
[data-testid="stHeader"] {background:#090909;}
[data-testid="stSidebar"] {background:#121212;border-right:1px solid #303030;}
.block-container {padding-top:2.6rem;padding-bottom:2rem;max-width:1600px;}
[data-testid="stMetric"] {background:#171717;border:1px solid #333;border-radius:12px;padding:15px;}
[data-testid="stMetricLabel"] {color:#B7B7B7;}
[data-testid="stMetricValue"] {font-size:1.85rem;}
h1,h2,h3 {letter-spacing:-.035em;}
[data-testid="stSidebar"] [role="radiogroup"] {gap:0.45rem;}
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] p {line-height:1.5;}
[data-testid="stPlotlyChart"] {background:#171717;border:1px solid #333;border-radius:12px;padding:6px;}
</style>''',unsafe_allow_html=True)

@st.cache_resource
def client():
    return MongoClient(os.getenv('MONGO_URI','mongodb://airquality-mongodb:27017/'),serverSelectionTimeoutMS=4000)

@st.cache_data(ttl=60)
def load():
    db=client()['airquality']
    return tuple(pd.DataFrame(list(db[n].find({}, {'_id':0}))) for n in ('indicadores','alertas','qualidade'))

@st.cache_data(ttl=20)
def health():
    base=os.getenv('AIRFLOW_URL','http://airquality-airflow:8080').rstrip('/')
    try:
        r=requests.get(base+'/health',timeout=4); r.raise_for_status(); return r.json(),None
    except (requests.RequestException,ValueError):
        return {},'Não foi possível consultar o servidor web do Airflow.'

@st.cache_data(ttl=20)
def latest_run():
    base=os.getenv('AIRFLOW_URL','http://airquality-airflow:8080').rstrip('/')
    user=os.getenv('AIRFLOW_USER',''); password=os.getenv('AIRFLOW_PASSWORD','')
    if not user or not password: return None,[],'Configure o usuário de leitura da API do Airflow (ver guia de instalação).'
    url=base+'/api/v1/dags/airquality_pipeline/dagRuns'
    try:
        r=requests.get(url,params={'limit':1,'order_by':'-execution_date'},auth=(user,password),timeout=5)
        r.raise_for_status(); runs=r.json().get('dag_runs',[])
        if not runs: return None,[],'Nenhuma execução encontrada.'
        run=runs[0]
        r=requests.get(url+'/'+quote(run['dag_run_id'],safe='')+'/taskInstances',auth=(user,password),timeout=5)
        r.raise_for_status(); return run,r.json().get('task_instances',[]),None
    except requests.HTTPError as e:
        return None,[],f'API do Airflow retornou HTTP {e.response.status_code}. Verifique autenticação e permissões.'
    except (requests.RequestException,ValueError,KeyError):
        return None,[],'Não foi possível consultar as execuções do Airflow.'

with st.sidebar:
    st.markdown('### AirQuality')
    st.caption('ANALYTICS / BIG DATA')
    page=st.radio('Navegação',['Visão geral','Análise ambiental','Central de alertas','Qualidade dos dados','Monitoramento','Lakehouse'],label_visibility='collapsed')
    st.divider()
    if st.button('↻ Atualizar dados',use_container_width=True):
        load.clear(); health.clear(); latest_run.clear(); pagina_lakehouse.consultar.clear(); st.rerun()

if page == 'Lakehouse':
    pagina_lakehouse.mostrar()
    st.stop()

try:
    client().admin.command('ping')
    indicators,alerts,quality=load()
except PyMongoError:
    st.error('MongoDB indisponível. Confira o contêiner e a rede mybridge.'); st.stop()
if indicators.empty:
    st.warning('Nenhum indicador encontrado. Execute o pipeline antes de abrir o painel.'); st.stop()
indicators['dia']=pd.to_datetime(indicators['dia']).dt.normalize()
indicators=indicators.sort_values('dia')
if indicators['dia'].duplicated().any():
    st.error('Existem dias duplicados na coleção de indicadores. Valide o carregamento do MongoDB.'); st.stop()
alerts=enrich_alerts(alerts)
first,last=indicators.dia.min().date(),indicators.dia.max().date()
with st.sidebar:
    st.caption('PERÍODO DE ANÁLISE')
    period=st.date_input('Intervalo',value=(first,last),min_value=first,max_value=last,format='DD/MM/YYYY')
    st.divider(); st.success('MongoDB conectado'); st.caption('Dados históricos • não são medições em tempo real')
if len(period)!=2: st.info('Selecione a data inicial e final.'); st.stop()
start,end=period
data=filter_dates(indicators,'dia',start,end)
a=filter_dates(alerts,'timestamp',start,end)
present,missing,cov=coverage(data,start,end)
measurements=data['total_medicoes'].sum()

def header(title,desc):
    st.title(title); st.caption(desc)

def metric_row(items):
    for col,(label,value) in zip(st.columns(len(items)),items): col.metric(label,value)

def metrics():
    metric_row([('Medições',fmt(measurements)),('Eventos de alerta',fmt(len(a))),('Temperatura · média diária',fmt(data.temperatura_media.mean(),1)+' °C'),('Umidade · média diária',fmt(data.umidade_media.mean(),1)+'%')])

def chart(fig,key):
    st.plotly_chart(fig,use_container_width=True,key=key,config={'displaylogo':False,'scrollZoom':False,'doubleClick':'reset','modeBarButtonsToRemove':['zoom2d','select2d','lasso2d'],'responsive':True},theme=None)

def table(df,key,label='registros'):
    shown=display_table(df)
    q=st.text_input('Pesquisar '+label,placeholder='Data, poluente ou valor...',key=key+'_search',help='Digite e pressione Enter para exibir somente os registros encontrados.')
    found=search_rows(shown,q)
    st.caption(f'{fmt(len(found))} de {fmt(len(shown))} {label} encontrados')
    if found.empty: st.info('Nenhum resultado para esta pesquisa.')
    else:
        configs={c:st.column_config.NumberColumn(format='%.2f') for c in found.select_dtypes(include='float').columns}
        st.dataframe(found,hide_index=True,use_container_width=True,column_config=configs)
    st.download_button('Baixar resultados (CSV)',found.to_csv(index=False,sep=';',decimal=',').encode('utf-8-sig'),file_name=key+'.csv',mime='text/csv',key=key+'_csv',disabled=found.empty)

def time_controls(key):
    total=(end-start).days+1
    state='win_'+key; pos='pos_'+key
    choice=st.radio('Janela do gráfico',['7 dias','30 dias','90 dias','180 dias','Tudo'],index=4,horizontal=True,key=state)
    n=min(total,{'7 dias':7,'30 dias':30,'90 dias':90,'180 dias':180,'Tudo':total}[choice])
    maxpos=total-n
    # Cada intervalo tem sua própria posição; evita valores fora da faixa ao trocar filtros.
    pos=pos+f'_{start}_{end}_{n}'
    if maxpos==0: return (start,end)
    if pos not in st.session_state: st.session_state[pos]=maxpos
    def advance(delta): st.session_state[pos]=max(0,min(maxpos,st.session_state[pos]+delta))
    step=max(1,n//4)
    l,m,r=st.columns([1,4,1]); l.button('← Anterior',key=pos+'_prev',on_click=advance,args=(-step,),disabled=st.session_state[pos]==0)
    r.button('Próximo →',key=pos+'_next',on_click=advance,args=(step,),disabled=st.session_state[pos]==maxpos)
    off=m.slider('Posição no histórico',0,maxpos,key=pos,label_visibility='collapsed')
    s=start+timedelta(days=off); e=s+timedelta(days=n-1)
    st.caption(f'Janela: {s:%d/%m/%Y} a {e:%d/%m/%Y} • utilize também a barra inferior do gráfico.')
    return s,e

if page=='Visão geral':
    header('Visão geral','Indicadores históricos de qualidade do ar • AirQuality Analytics')
    metrics(); st.divider()
    left,right=st.columns([2,1])
    with left:
        st.subheader('Tendência de CO')
        chart(timeline(data,['co_medio'],start,end,'CO médio'), 'overview_line')
    with right:
        st.subheader('Cobertura temporal')
        st.metric('Dias com medições',fmt(present)); st.progress(cov/100); st.caption(f'{fmt(cov,1)}% do intervalo • {fmt(missing)} dias sem registros')
        st.metric('Eventos por medição',fmt(len(a)/measurements,2) if measurements else '—',help='Uma medição pode gerar alertas para mais de um poluente.')
        st.caption('Alertas são definidos por limites estatísticos P95, não por limites legais.')
    st.subheader('Resumo por poluente')
    counts=a.groupby('poluente').size() if not a.empty else pd.Series(dtype=int)
    metric_row([(label,fmt(counts.get(k,0))) for k,label in POLLUTANTS.items()])

elif page=='Análise ambiental':
    header('Análise ambiental','Explore as séries históricas e compare períodos.')
    if data.empty: st.info('Nenhuma medição no intervalo.'); st.stop()
    metrics()
    col=st.selectbox('Poluente',['co_medio','no2_medio','nox_medio'],format_func=lambda c:FULL_NAMES[c])
    st.caption('Concentrações nas unidades originais do dataset; confirme o dicionário da base para rotulagem física.')
    moving=st.checkbox('Exibir médias móveis de 7 e 30 dias',value=True)
    window=time_controls('env')
    chart(timeline(data,[col],start,end,LABELS[col],moving,window),'env_line')
    st.caption('Lacunas indicam datas sem registros. Médias móveis exigem todos os dias da janela; não preenchem ausências.')
    c1,c2=st.columns(2)
    with c1:
        st.subheader('Temperatura'); chart(timeline(data,['temperatura_media','temperatura_maxima','temperatura_minima'],start,end,'°C',window=window),'temp')
    with c2:
        st.subheader('Umidade relativa'); chart(timeline(data,['umidade_media'],start,end,'%',window=window),'hum')
    st.subheader('Comparação entre períodos')
    n=(end-start).days+1
    default_b=(max(first,start-timedelta(days=n)),max(first,start-timedelta(days=1))) if start>first else (first,min(last,first+timedelta(days=n//2)))
    p=st.date_input('Período B',value=default_b,min_value=first,max_value=last,format='DD/MM/YYYY',key='compare')
    if len(p)==2:
        b=filter_dates(indicators,'dia',p[0],p[1])
        comp=[]
        for c in ['co_medio','no2_medio','nox_medio','temperatura_media','umidade_media']:
            x,y=data[c].mean(),b[c].mean(); comp.append({'Indicador':LABELS[c],'Período A':x,'Período B':y,'Diferença A − B':x-y})
        st.dataframe(pd.DataFrame(comp).round(2),hide_index=True,use_container_width=True)
        st.caption(f'A: {present} dias com dados • B: {b.dia.nunique()} dias com dados. Médias dos indicadores diários; não ponderadas pelo número de medições.')
    st.subheader('Correlação entre médias diárias')
    corr=data[['co_medio','no2_medio','nox_medio','temperatura_media','umidade_media']].rename(columns=LABELS).corr(min_periods=3)
    f=go.Figure(go.Heatmap(z=corr.to_numpy(),x=corr.columns,y=corr.index,zmin=-1,zmax=1,colorscale='RdBu',text=corr.round(2).to_numpy(),texttemplate='%{text}',hoverongaps=False)); chart(style(f,420),'corr')
    st.caption('Coeficiente de Pearson; associação não implica causalidade. São indicadores diários, não registros individuais.')
    st.subheader('Consultar indicadores'); table(data,'indicadores')

elif page=='Central de alertas':
    header('Central de alertas','Eventos acima do percentil 95 de cada poluente no processamento.')
    if a.empty: st.info('Nenhum alerta no período.'); st.stop()
    choice=st.multiselect('Poluentes',list(POLLUTANTS),default=list(POLLUTANTS),format_func=lambda c:POLLUTANTS[c])
    hours=st.slider('Horário dos eventos (hora do dia)',0,23,(0,23))
    af=a[a.poluente.isin(choice) & a.timestamp.dt.hour.between(*hours)].copy()
    if af.empty: st.info('Nenhum evento para os filtros.'); st.stop()
    count=af.groupby('poluente').size().reindex(choice,fill_value=0).sort_values(ascending=False)
    metric_row([('Eventos',fmt(len(af))),('Maior excesso relativo',fmt(af.excesso_pct.max(),1)+'%'),('Dias com eventos',fmt(af.timestamp.dt.normalize().nunique()))])
    st.subheader('Comparação de alertas')
    metric_row([(POLLUTANTS[k],f'{fmt(v)} · {fmt(v/len(af)*100,1)}%') for k,v in count.items()])
    deviation=count-count.mean(); f=go.Figure(go.Bar(x=deviation.values,y=[POLLUTANTS[k] for k in count.index],orientation='h',marker_color=['#F59E0B' if v>=0 else '#60A5FA' for v in deviation],customdata=count.values,text=[f'{v:+.1f}' for v in deviation],textposition='outside',hovertemplate='%{y}<br>Total: %{customdata}<br>Desvio: %{x:.1f}<extra></extra>')); f.update_xaxes(title='Diferença em relação à média dos poluentes selecionados'); f.update_yaxes(autorange='reversed'); chart(style(f,300),'deviation')
    st.caption('Quantidades semelhantes são esperadas pelo método P95. Não representam gravidade clínica ou legal.')
    st.subheader('Intensidade dos eventos')
    f=go.Figure()
    for i,k in enumerate(choice):
        vals=af.loc[af.poluente==k,'excesso_pct'].dropna()
        if len(vals): f.add_trace(go.Box(y=vals,name=POLLUTANTS[k],marker_color=COLORS[i%4],boxpoints='outliers'))
    f.update_yaxes(title='Excesso acima do P95 (%)'); chart(style(f,360),'severity')
    st.caption('Excesso = (valor / limite − 1) × 100; compara desvios relativos, não toxicidade.')
    st.subheader('Mapa de calor de eventos')
    dow=['Seg','Ter','Qua','Qui','Sex','Sáb','Dom']; heat=pd.crosstab(af.timestamp.dt.dayofweek,af.timestamp.dt.hour).reindex(index=range(7),columns=range(24),fill_value=0)
    f=go.Figure(go.Heatmap(z=heat.values,x=[f'{h:02d}h' for h in range(24)],y=dow,colorscale=[[0,'#202020'],[.5,'#B45309'],[1,'#FCD34D']],colorbar=dict(title='Eventos'),hovertemplate='%{y} %{x}<br>%{z} eventos<extra></extra>')); f.update_yaxes(autorange='reversed'); chart(style(f,340),'heat')
    st.caption('Contagem de eventos após filtros, não taxa por hora; zero pode incluir horários sem medições ou horários excluídos.')
    day_counts=af.groupby(af.timestamp.dt.normalize()).size(); ranked=day_counts.nlargest(10).rename('eventos').reset_index(); ranked.columns=['dia','eventos']
    l,r=st.columns([1,2]);
    with l:
        st.subheader('Dias com mais alertas'); st.dataframe(display_table(ranked),hide_index=True,use_container_width=True)
    with r:
        st.subheader('Evolução diária'); series=data[['dia']].copy(); series['eventos']=series.dia.map(day_counts).fillna(0); chart(timeline(series,['eventos'],start,end,'Eventos'), 'daily_alerts')
    st.subheader('Consultar eventos'); table(af.sort_values('timestamp',ascending=False)[['timestamp','poluente','valor','limite','excesso_pct','alerta']],'alertas','eventos')

elif page=='Qualidade dos dados':
    header('Qualidade dos dados','Integridade do processamento e cobertura temporal são medidas distintas.')
    st.subheader('Cobertura do intervalo selecionado')
    metric_row([('Dias com dados',fmt(present)),('Dias sem dados',fmt(missing)),('Cobertura',fmt(cov,1)+'%')]); st.progress(cov/100)
    grid=daily_grid(data,start,end); grid['medicoes']=grid.total_medicoes
    f=go.Figure(go.Bar(x=grid.dia,y=grid.medicoes,marker_color='#34D399',name='Medições')); gap=grid[grid.medicoes.isna()]; f.add_trace(go.Scatter(x=gap.dia,y=[0]*len(gap),mode='markers',name='Sem dados',marker=dict(color='#F59E0B',symbol='x',size=7))); f.update_xaxes(tickformat='%d/%m/%Y',rangeslider=dict(visible=True,thickness=.1)); f.update_yaxes(title='Medições',fixedrange=True); chart(style(f,340),'coverage')
    with st.expander('Consultar datas sem registros'):
        table(gap[['dia']],'lacunas','datas')
    st.divider(); st.subheader('Validação global do último processamento'); st.caption('Este relatório global não muda com o filtro de datas.')
    if quality.empty: st.warning('Relatório não disponível.')
    else:
        q=quality.iloc[0]; keys=['registros_recebidos','registros_processados','registros_descartados','horarios_repetidos','co_ausente','no2_ausente','temperatura_ausente','umidade_ausente']; labels=['Recebidos','Processados','Descartados','Horários repetidos','CO ausente','NO₂ ausente','Temperatura ausente','Umidade ausente']; rec=q.get(keys[0]); proc=q.get(keys[1]); rate=100*proc/rec if pd.notna(rec) and pd.notna(proc) and rec>0 else None
        metric_row([('Taxa processada',fmt(rate,1)+'%' if rate is not None else '—'),('Descartados',fmt(q.get(keys[2]))),('Horários repetidos',fmt(q.get(keys[3])))])
        if rate is not None: st.progress(min(1,max(0,rate/100)))
        for i,(k,label) in enumerate(zip(keys,labels)):
            v=q.get(k); l,r,s=st.columns([3,1,2]); l.write(label); r.write(fmt(v));
            if pd.isna(v): s.caption('Não informado')
            elif i<2: s.caption('Contagem')
            elif v==0: s.markdown(':green[Sem ocorrências]')
            else: s.markdown(':orange[Revisar]')
        st.caption('Ausências verificadas somente nas quatro variáveis monitoradas pelo Spark e nos registros tratados. Não é uma garantia de completude da origem.')
        with st.expander('Relatório original'): st.dataframe(quality,hide_index=True,use_container_width=True)
        st.download_button('Baixar relatório (CSV)',quality.to_csv(index=False,sep=';',decimal=',').encode('utf-8-sig'),'qualidade.csv','text/csv')

else:
    header('Monitoramento','Estado consultado diretamente nos serviços; nenhuma execução é disparada pelo painel.')
    h,err=health(); st.subheader('Conectividade')
    metric_row([('MongoDB','Conectado'),('Airflow / banco',h.get('metadatabase',{}).get('status','Não verificado')),('Airflow / scheduler',h.get('scheduler',{}).get('status','Não verificado'))])
    if err: st.warning(err)
    st.subheader('Coleções MongoDB')
    metric_row([('Indicadores',fmt(len(indicators))),('Eventos',fmt(len(alerts))),('Relatórios',fmt(len(quality)))])
    st.subheader('Última execução da DAG')
    run,tasks,err=latest_run()
    if err: st.info(err)
    if run:
        st.metric('Estado da execução',str(run.get('state','Não informado'))); st.caption('ID: '+run['dag_run_id'])
        lookup={t['task_id']:t for t in tasks}
        ordem = ['criar_topico','ingerir_dados','processar_dados','processar_lakehouse','validar_saida','carregar_mongodb']
        for name in sorted(lookup, key=lambda n: ordem.index(n) if n in ordem else len(ordem)):
            task=lookup.get(name,{}); state=task.get('state') or 'Sem estado'; l,r=st.columns([3,2]); l.write(name); r.write(state)
        st.caption('Horários UTC • início: '+str(run.get('start_date'))+' • fim: '+str(run.get('end_date')))
    st.link_button('Abrir Airflow','http://localhost:8080')
    st.caption('Consulta sob demanda, com cache de até 20 segundos. Kafka, Spark e MinIO não são sondados diretamente por esta tela.')
