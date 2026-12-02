import os

import pandas as pd
import plotly.graph_objects as go
import requests
import streamlit as st

from analytics import POLLUTANTS, fmt, style

API = os.getenv("LAKEHOUSE_API_URL", "http://airquality-api:8000").rstrip("/")


@st.cache_data(ttl=45, max_entries=64, show_spinner=False)
def consultar(caminho, **params):
    resposta = requests.get(f"{API}/lakehouse/tabelas{caminho}", params=params, timeout=(4, 45))
    resposta.raise_for_status()
    if caminho.endswith("/csv"):
        return resposta.content
    return resposta.json()


def mostrar():
    st.title("Lakehouse")
    st.caption("Histórico das tabelas Delta no MinIO • horários em UTC")
    try:
        painel()
    except requests.HTTPError as erro:
        st.error(f"A consulta ao Lakehouse retornou HTTP {erro.response.status_code}.")
    except (requests.RequestException, ValueError):
        st.error("A API do Lakehouse está indisponível. Confira a conexão ao MinIO e à FastAPI.")


def painel():
    tabelas = consultar("")
    for coluna, camada in zip(st.columns(3), ("bronze", "silver", "gold")):
        with coluna:
            st.subheader(camada.capitalize())
            for item in tabelas:
                if item["camada"] == camada:
                    st.metric(item["tabela"].capitalize(), fmt(item["registros"]),
                              help=f"Registros na versão {item['versao']}")
                    st.caption(f"Versão atual · {item['versao']}")

    st.divider()
    nomes = [t["tabela"] for t in tabelas]
    tabela = st.selectbox("Tabela", nomes, index=nomes.index("alertas"))
    caminho = f"/{tabela}"
    pagina = consultar(caminho + "/historico", limite=1000)
    historico = list(pagina["dados"])
    while len(historico) < pagina["total"]:
        parte = consultar(caminho + "/historico", limite=1000, offset=len(historico))["dados"]
        if not parte:
            break
        historico.extend(parte)
    if not historico:
        st.info("A tabela ainda não tem transações disponíveis.")
        return
    h = pd.DataFrame(historico)
    h["gravado_em"] = pd.to_datetime(h.gravado_em, utc=True).dt.strftime("%d/%m/%Y %H:%M:%S UTC")
    st.subheader("Histórico de transações")
    st.dataframe(h.rename(columns={"versao": "Versão", "gravado_em": "Gravação", "operacao": "Operação",
                                   "parametros": "Parâmetros", "metricas": "Métricas"}),
                 hide_index=True, use_container_width=True)

    st.subheader("Comparar versões")
    versoes = h.versao.tolist()
    a, b = st.columns(2)
    origem = a.selectbox("Versão de origem", versoes, index=min(1, len(versoes)-1), key=tabela+"_origem")
    destino = b.selectbox("Versão de destino", versoes, key=tabela+"_destino")
    comp = consultar(caminho + "/comparar", origem=origem, destino=destino)
    for col, (rotulo, valor) in zip(st.columns(4), [
        (f"Registros · v{origem}", fmt(comp["origem"])), (f"Registros · v{destino}", fmt(comp["destino"])),
        ("Diferença absoluta", fmt(comp["diferenca_absoluta"])),
        ("Variação", "—" if comp["percentual"] is None else fmt(comp["percentual"], 2) + "%"),
    ]):
        col.metric(rotulo, valor)
    if comp["por_poluente"]:
        contagens = comp["por_poluente"]
        grafico = go.Figure()
        for chave, versao in [("origem", origem), ("destino", destino)]:
            grafico.add_bar(name=f"{chave.capitalize()} · v{versao}",
                            x=[POLLUTANTS.get(p, p) for p in contagens], y=[v[chave] for v in contagens.values()])
        grafico.update_layout(barmode="group")
        grafico.update_yaxes(title="Alertas estatísticos")
        st.plotly_chart(style(grafico), theme=None, use_container_width=True)

    st.subheader("Registros históricos")
    versao = st.selectbox("Versão para consulta e exportação", versoes, key=tabela+"_previa")
    busca = st.text_input("Pesquisar nos registros", max_chars=200, placeholder="Data ISO, texto ou valor")
    filtros = {"busca": busca}
    if tabela == "alertas":
        poluente = st.selectbox("Poluente", [None, *POLLUTANTS], format_func=lambda p: POLLUTANTS.get(p, "Todos"))
        if poluente:
            filtros["poluente"] = poluente

    recurso = f"{caminho}/versoes/{versao}"
    selecao = (recurso, tuple(filtros.items()))
    if st.session_state.get("lakehouse_selecao") != selecao:
        st.session_state.lakehouse_selecao = selecao
        st.session_state.lakehouse_offset = 0
    offset = st.session_state.lakehouse_offset
    tamanho = 100
    leitura = consultar(recurso, limite=tamanho, offset=offset, **filtros)
    total = leitura["total"]
    if total:
        st.caption(f"{fmt(offset + 1)}–{fmt(offset + leitura['retornados'])} de {fmt(total)} registros")
        st.dataframe(pd.DataFrame(leitura["dados"]), use_container_width=True, hide_index=True)
        ant, prox = st.columns(2)
        for col, rotulo, pos, desabilitado in [
            (ant, "Anterior", offset - tamanho, offset == 0),
            (prox, "Próxima", offset + tamanho, offset + tamanho >= total),
        ]:
            if col.button(rotulo, disabled=desabilitado):
                st.session_state.lakehouse_offset = pos
                st.rerun()
        if st.button("Preparar CSV dos resultados"):
            st.download_button("Baixar CSV", consultar(recurso + "/csv", **filtros),
                               f"{tabela}-v{versao}.csv", "text/csv")
    else:
        st.info("Nenhum registro corresponde aos filtros desta versão.")
