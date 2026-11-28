"""Painel do Censo da Educação Superior (Parte 2) — Supabase × MongoDB Atlas.

Rodar localmente:   streamlit run app/streamlit_app.py
Credenciais:        .streamlit/secrets.toml (modelo em .streamlit/secrets.toml.example; nunca versionar)
"""
from __future__ import annotations

import json
import time
from datetime import datetime
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

from fontes import UF_CODIGO, Filtros, FonteMongo, FontePostgres

AQUI = Path(__file__).resolve().parent
RESULTADOS = AQUI.parent / "benchmarks" / "resultados.csv"
MALHA = AQUI / "assets" / "malha_uf.geojson"
FONTE_DADOS = "Fonte: INEP – Censo da Educação Superior (microdados); IBGE – população residente. Elaboração própria."
# paleta acessível (Okabe–Ito)
CORES = ["#0072B2", "#E69F00", "#009E73", "#CC79A7", "#56B4E9", "#D55E00", "#F0E442", "#000000"]
REGIOES = ["Norte", "Nordeste", "Sudeste", "Sul", "Centro-Oeste"]
UF_REGIAO = {**{u: "Norte" for u in ("RO", "AC", "AM", "RR", "PA", "AP", "TO")},
             **{u: "Nordeste" for u in ("MA", "PI", "CE", "RN", "PB", "PE", "AL", "SE", "BA")},
             **{u: "Sudeste" for u in ("MG", "ES", "RJ", "SP")}, **{u: "Sul" for u in ("PR", "SC", "RS")},
             **{u: "Centro-Oeste" for u in ("MS", "MT", "GO", "DF")}}

st.set_page_config(page_title="Ensino superior no Brasil", page_icon="🎓", layout="wide")


@st.cache_data
def malha_para_plotly() -> dict:
    """Malha de UFs do IBGE com os anéis no sentido que o Plotly espera.

    A malha segue a RFC 7946 (anel externo anti-horário), mas o Plotly desenha com d3-geo, que exige o anel
    externo no sentido horário; sem inverter, cada estado vira "o mundo menos o estado" e o mapa fica um
    retângulo de uma cor só.
    """
    def area(anel):  # área com sinal (shoelace): > 0 = anti-horário
        return sum(x1 * y2 - x2 * y1 for (x1, y1), (x2, y2) in zip(anel, anel[1:])) / 2

    def ajustar(poligono):  # externo horário, buracos anti-horários
        return [anel[::-1] if (area(anel) > 0) == (i == 0) else anel for i, anel in enumerate(poligono)]

    geo = json.loads(MALHA.read_text(encoding="utf-8"))
    for f in geo["features"]:
        g = f["geometry"]
        if g["type"] == "Polygon":
            g["coordinates"] = ajustar(g["coordinates"])
        elif g["type"] == "MultiPolygon":
            g["coordinates"] = [ajustar(p) for p in g["coordinates"]]
    return geo


# ======================================================================= conexões (reaproveitadas)
@st.cache_resource(show_spinner="Conectando ao Supabase…")
def conexao_postgres():
    import psycopg
    # prepare_threshold=None: compatível com o pooler do Supabase em modo transação (porta 6543)
    return psycopg.connect(st.secrets["supabase"]["url"], autocommit=True, prepare_threshold=None,
                           connect_timeout=15)


@st.cache_resource(show_spinner="Conectando ao MongoDB Atlas…")
def conexao_mongo():
    from pymongo import MongoClient
    cliente = MongoClient(st.secrets["mongodb"]["uri"], serverSelectionTimeoutMS=15000)
    return cliente[st.secrets["mongodb"].get("db", "dw_censo_superior")]


def fonte(nome: str):
    if nome.startswith("Supabase"):
        conn = conexao_postgres()
        if conn.closed:
            conexao_postgres.clear()
            conn = conexao_postgres()
        return FontePostgres(conn)
    return FonteMongo(conexao_mongo())


def na_fonte(nome: str, acao):
    """Executa `acao(fonte)` e, se a conexão do Postgres tiver caído, reconecta e tenta mais uma vez.

    A conexão fica em st.cache_resource; o pooler do Supabase a encerra depois de um tempo ocioso e o
    psycopg só percebe na consulta seguinte (OperationalError "SSL SYSCALL error: EOF detected").
    """
    import psycopg
    try:
        return acao(fonte(nome))
    except psycopg.OperationalError:
        if not nome.startswith("Supabase"):
            raise
        conexao_postgres.clear()
        return acao(fonte(nome))


# ======================================================================= consultas com cache
@st.cache_data(ttl=600, show_spinner=False)
def consultar(nome_fonte: str, metodo: str, filtros: Filtros) -> tuple[pd.DataFrame, float, str]:
    df, ms = na_fonte(nome_fonte, lambda f: getattr(f, metodo)(filtros))
    return df, ms, datetime.now().strftime("%H:%M:%S")


@st.cache_data(ttl=3600, show_spinner=False)
def intervalo_anos(nome_fonte: str) -> tuple[int, int]:
    a, b = na_fonte(nome_fonte, lambda f: f.anos())
    return int(a), int(b)


def q(metodo: str, filtros: Filtros) -> pd.DataFrame:
    """Executa (ou pega do cache) e registra o tempo de resposta e a fonte usada."""
    t0 = time.perf_counter()
    df, ms, hora = consultar(st.session_state.fonte, metodo, filtros)
    em_cache = (time.perf_counter() - t0) * 1000 < ms * 0.5
    st.session_state.log.append({"consulta": metodo, "fonte": st.session_state.fonte,
                                 "tempo no banco (ms)": round(ms, 1), "cache": "sim" if em_cache else "não",
                                 "consultado às": hora})
    st.caption(f"⏱ {ms:,.0f} ms no banco · {st.session_state.fonte}" + (" · do cache" if em_cache else ""))
    return df


def num(x) -> str:
    return "–" if x is None or pd.isna(x) else f"{x:,.0f}".replace(",", ".")


def rodape(fig):
    fig.update_layout(margin=dict(t=60, b=70, l=10, r=10), colorway=CORES, legend_title_text="",
                      font=dict(size=13))
    fig.add_annotation(text=FONTE_DADOS, xref="paper", yref="paper", x=0, y=-0.22, showarrow=False,
                       font=dict(size=10, color="#666"), xanchor="left")
    return fig


# ======================================================================= barra lateral
st.session_state.setdefault("log", [])
with st.sidebar:
    st.header("Fonte de dados")
    st.session_state.fonte = st.radio("Banco consultado", ["Supabase (PostgreSQL)", "MongoDB Atlas"],
                                      help="As duas fontes têm os mesmos dados; os números devem ser iguais.")
    st.header("Filtros")
    try:
        a0, a1 = intervalo_anos(st.session_state.fonte)
    except Exception as e:  # noqa: BLE001
        st.error(f"Não foi possível conectar: {e}")
        st.stop()
    anos = st.slider("Período", a0, a1, (max(a0, a1 - 10), a1))
    regioes = st.multiselect("Região", REGIOES)
    opcoes_uf = sorted(u for u, r in UF_REGIAO.items() if not regioes or r in regioes)
    ufs = st.multiselect("UF", opcoes_uf)
    modalidades = st.multiselect("Modalidade", ["Presencial", "EAD"])
    redes = st.multiselect("Rede", ["Pública", "Privada"])
    filtros = Filtros(anos[0], anos[1], tuple(regioes), tuple(ufs), tuple(modalidades), tuple(redes))
    st.caption("Os filtros são aplicados na consulta ao banco (WHERE / $match), não depois de trazer os dados.")
    if st.button("Limpar cache"):
        st.cache_data.clear()

st.title("Ensino superior de graduação no Brasil")
st.caption(f"Período {anos[0]}–{anos[1]}"
           + (f" · {', '.join(regioes)}" if regioes else "") + (f" · {', '.join(ufs)}" if ufs else "")
           + (f" · {', '.join(modalidades)}" if modalidades else "") + (f" · rede {', '.join(redes)}" if redes else ""))

aba_geral, aba_analises, aba_desempenho = st.tabs(["Visão geral", "Análises", "Desempenho"])

# ======================================================================= visão geral
with aba_geral:
    ind = q("indicadores", filtros)
    r = ind.iloc[0] if len(ind) else pd.Series(dtype=float)
    serie = q("serie", filtros)
    tot_ano = serie.groupby("ano")[["qt_ing", "qt_mat"]].sum()
    var = None
    if len(tot_ano) > 1 and tot_ano["qt_mat"].iloc[0]:
        var = 100 * (tot_ano["qt_mat"].iloc[-1] / tot_ano["qt_mat"].iloc[0] - 1)
    c1, c2, c3, c4 = st.columns(4)
    c1.metric(f"Matrículas em {anos[1]}", num(r.get("qt_mat_ultimo_ano")),
              f"{var:+.1f}% desde {anos[0]}" if var is not None else None)
    c2.metric(f"Ingressantes {anos[0]}–{anos[1]}", num(r.get("qt_ing")))
    ead = r.get("qt_mat_ead_ultimo_ano")
    c3.metric(f"Matrículas em EAD ({anos[1]})",
              f"{100 * ead / r['qt_mat_ultimo_ano']:.1f}%" if r.get("qt_mat_ultimo_ano") else "–")
    c4.metric("Ingressantes mulheres", f"{100 * r['qt_ing_fem'] / r['qt_ing']:.1f}%" if r.get("qt_ing") else "–")

    if len(serie):
        ing = serie.pivot_table(index="ano", columns="ds_modalidade_ensino", values="qt_ing", aggfunc="sum").fillna(0)
        titulo = "Ingressantes por modalidade"
        if {"EAD", "Presencial"} <= set(ing.columns):
            virada = ing.index[ing["EAD"] > ing["Presencial"]]
            titulo = (f"O EAD passou o presencial em ingressantes em {virada[0]}" if len(virada)
                      else "O presencial ainda recebe mais ingressantes que o EAD")
        fig = px.line(serie, x="ano", y="qt_ing", color="ds_modalidade_ensino", markers=True, title=titulo,
                      labels={"ano": "Ano", "qt_ing": "Ingressantes (pessoas)", "ds_modalidade_ensino": ""})
        st.plotly_chart(rodape(fig), use_container_width=True)

    rede = q("por_rede", filtros)
    if len(rede):
        fig = px.area(rede, x="ano", y="qt_mat", color="ds_rede", groupnorm="percent",
                      title="Participação de cada rede nas matrículas",
                      labels={"ano": "Ano", "qt_mat": "% das matrículas", "ds_rede": ""})
        st.plotly_chart(rodape(fig), use_container_width=True)

# ======================================================================= análises
with aba_analises:
    uf = q("por_uf", filtros)
    if len(uf):
        uf["tx_mat_100mil"] = 1e5 * uf["qt_mat"] / uf["populacao"]
        uf["co_uf"] = uf["sg_uf"].map(UF_CODIGO).astype(str)  # a malha do IBGE usa codarea como texto
        topo = uf.sort_values("tx_mat_100mil", ascending=False).iloc[0]
        base = uf.sort_values("tx_mat_100mil").iloc[0]
        titulo = (f"Em {anos[1]}, {topo.sg_uf} tem {topo.tx_mat_100mil / base.tx_mat_100mil:.1f}× mais matrículas "
                  f"por habitante que {base.sg_uf}")
        if MALHA.exists():
            geo = malha_para_plotly()
            fig = px.choropleth(uf, geojson=geo, locations="co_uf", featureidkey="properties.codarea",
                                color="tx_mat_100mil", hover_name="sg_uf", color_continuous_scale="Blues",
                                labels={"tx_mat_100mil": "Matrículas por<br>100 mil hab."}, title=titulo)
            fig.update_geos(fitbounds="locations", visible=False)
        else:
            fig = px.bar(uf.sort_values("tx_mat_100mil"), x="tx_mat_100mil", y="sg_uf", orientation="h", title=titulo,
                         labels={"tx_mat_100mil": "Matrículas por 100 mil habitantes", "sg_uf": "UF"})
        st.plotly_chart(rodape(fig), use_container_width=True)

    perfil = q("perfil", filtros)
    if len(perfil):
        p = perfil.assign(**{
            "% mulheres": 100 * perfil.qt_ing_fem / perfil.qt_ing,
            "% pretos, pardos e indígenas": 100 * perfil.qt_ing_ppi / perfil.qt_ing,
            "% com 25 anos ou mais": 100 * perfil.qt_ing_25_mais / perfil.qt_ing}).melt(
            id_vars="ano", value_vars=["% mulheres", "% pretos, pardos e indígenas", "% com 25 anos ou mais"])
        ppi = p[p.variable == "% pretos, pardos e indígenas"].sort_values("ano")
        delta = ppi.value.iloc[-1] - ppi.value.iloc[0] if len(ppi) > 1 else 0
        fig = px.line(p, x="ano", y="value", color="variable", markers=True,
                      title=f"A participação de PPI entre os ingressantes variou {delta:+.1f} pontos no período",
                      labels={"ano": "Ano", "value": "% dos ingressantes", "variable": ""})
        st.plotly_chart(rodape(fig), use_container_width=True)

    col1, col2 = st.columns(2)
    with col1:
        mun = q("top_municipios", filtros)
        st.subheader(f"Municípios com mais matrículas em {anos[1]} (recorte da fato)")
        st.dataframe(mun.rename(columns={"no_municipio": "Município", "sg_uf": "UF", "qt_mat": "Matrículas"}),
                     hide_index=True, use_container_width=True)
        st.caption("A fato carregada nos bancos é uma amostra de cursos (ver relatório): os valores são do recorte, "
                   "não totais do Brasil.")
    with col2:
        if len(perfil):
            perfil["tx_desvinculacao"] = 100 * perfil.qt_desvinculado / (perfil.qt_desvinculado + perfil.qt_mat)
            fig = px.bar(perfil, x="ano", y="tx_desvinculacao", title="Taxa de desvinculação por ano",
                         labels={"ano": "Ano", "tx_desvinculacao": "% desvinculados / (matr. + desv.)"})
            st.plotly_chart(rodape(fig), use_container_width=True)

# ======================================================================= desempenho
with aba_desempenho:
    if not RESULTADOS.exists():
        st.info("benchmarks/resultados.csv ainda não existe: rode python -m benchmarks.executar todos")
    else:
        res = pd.read_csv(RESULTADOS)
        res["tempo_num"] = pd.to_numeric(res["tempo_s"], errors="coerce")
        quentes = res[(res["fria"].astype(str) != "True") & res["tempo_num"].notna()]
        e1 = quentes[quentes.experimento == "E1"]
        if len(e1):
            m = e1.groupby(["tecnologia", "fracao_dados"], as_index=False)["tempo_num"].median()
            fig = px.line(m, x="fracao_dados", y="tempo_num", color="tecnologia", markers=True, log_y=True,
                          title="Tempo por tecnologia conforme o volume de dados (mediana)",
                          labels={"fracao_dados": "Fração da base", "tempo_num": "Tempo (s, escala log)"})
            st.plotly_chart(fig, use_container_width=True)
            falhas = res[(res.experimento == "E1") & res["tempo_num"].isna()]
            if len(falhas):
                st.warning("Falhas registradas: " + "; ".join(f"{r.tecnologia} f={r.fracao_dados}: {r.tempo_s}"
                                                              for r in falhas.itertuples()))
        e2 = quentes[quentes.experimento == "E2"]
        if len(e2):
            m = e2.groupby("executores", as_index=False)["tempo_num"].median()
            m["speedup"] = m.tempo_num.iloc[0] / m.tempo_num
            fig = px.line(m, x="executores", y="speedup", markers=True, title="Speedup conforme o número de executores",
                          labels={"executores": "Executores", "speedup": "Speedup (× 1 executor)"})
            fig.add_scatter(x=m.executores, y=m.executores, mode="lines", name="ideal", line=dict(dash="dot"))
            st.plotly_chart(fig, use_container_width=True)
        e9 = quentes[quentes.experimento == "E9"]
        if len(e9):
            m = e9.groupby(["consulta", "tecnologia"], as_index=False)["tempo_num"].median()
            fig = px.bar(m, x="consulta", y="tempo_num", color="tecnologia", barmode="group", log_y=True,
                         title="As 10 consultas: Spark SQL × Supabase × MongoDB Atlas (mediana)",
                         labels={"tempo_num": "Tempo no cliente (s, escala log)", "consulta": ""})
            st.plotly_chart(fig, use_container_width=True)
        st.dataframe(res.drop(columns=["tempo_num"]), use_container_width=True, hide_index=True)

    st.subheader("Consultas desta sessão")
    st.dataframe(pd.DataFrame(st.session_state.log).tail(30), use_container_width=True, hide_index=True)
st.session_state.log = st.session_state.log[-200:]
