"""Visualizações da Parte 2: analíticas (a partir da Gold) e de desempenho (benchmarks/resultados.csv).

Boas práticas da Parte 1: título que expressa a conclusão (calculada dos dados), eixos com unidade,
fonte no rodapé e paleta acessível (Okabe–Ito).

    python -m analise.visualizacoes          → reports/figuras/p2_*.png e p2_interativo_taxa_uf.html
"""
from __future__ import annotations

import json
import sys
import textwrap
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib.collections import PatchCollection  # noqa: E402
from matplotlib.patches import Polygon  # noqa: E402
from matplotlib.ticker import FuncFormatter  # noqa: E402

LOG_FMT = FuncFormatter(lambda v, _: f"{v:g}")

RAIZ = Path(__file__).resolve().parents[1]
FIG = RAIZ / "reports" / "figuras"
CORES = ["#0072B2", "#E69F00", "#009E73", "#CC79A7", "#56B4E9", "#D55E00", "#F0E442", "#000000"]
TEC_COR = {"pandas": "#E69F00", "duckdb": "#009E73", "pyspark_local": "#56B4E9", "pyspark_cluster": "#0072B2",
           "supabase": "#009E73", "mongodb_atlas": "#CC79A7"}
FONTE_DADOS = "Fonte: INEP – Censo da Educação Superior e ENADE (microdados); IBGE – população. Elaboração própria."
FONTE_BENCH = "Fonte: benchmarks/resultados.csv (mediana das repetições, sem a execução fria)."

plt.rcParams.update({"figure.dpi": 110, "axes.spines.top": False, "axes.spines.right": False, "font.size": 10,
                     "axes.titleweight": "bold", "axes.titlesize": 11.5, "axes.prop_cycle": plt.cycler(color=CORES)})


def salvar(fig, nome: str, fonte: str = FONTE_DADOS) -> Path:
    fig.text(0.01, 0.005, fonte, fontsize=7.5, color="#555", ha="left", va="bottom")
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    FIG.mkdir(parents=True, exist_ok=True)
    caminho = FIG / f"{nome}.png"
    fig.savefig(caminho, bbox_inches="tight")
    plt.close(fig)
    return caminho


def mil(x, _=None) -> str:
    return f"{x / 1e6:.1f} mi" if abs(x) >= 1e6 else f"{x / 1e3:.0f} mil" if abs(x) >= 1e3 else f"{x:.0f}"


# ======================================================================= dados
def carregar_gold(spark=None) -> dict[str, pd.DataFrame]:
    """Agregados pequenos da Gold em pandas (via Spark, que lê do HDFS)."""
    sys.path.insert(0, str(RAIZ))
    from spark import comum as K
    spark = spark or K.sessao("visualizacoes")
    nomes = ["agg_brasil_ano", "agg_uf_ano", "agg_perfil_ingressantes", "agg_area_ano", "agg_enade_curso"]
    d = {n: spark.read.parquet(f"{K.GOLD}/{n}").toPandas() for n in nomes}
    q9 = RAIZ / "reports" / "consultas" / "Q09_spark_completo.csv"
    if q9.exists():
        d["q09"] = pd.read_csv(q9)
    for df in d.values():
        if "ano" in df:
            df["ano"] = df["ano"].astype(int)
    return d


def malha() -> dict | None:
    for p in (RAIZ / "app" / "assets" / "malha_uf.geojson", RAIZ / "data" / "bronze" / "raw" / "ibge" / "malha_uf.geojson"):
        if p.exists():
            return json.loads(p.read_text(encoding="utf-8"))
    return None


# ======================================================================= analíticas
def a1_serie(d):
    s = d["agg_brasil_ano"].groupby(["ano", "ds_modalidade_ensino"])["qt_ing"].sum().unstack().fillna(0)
    fig, ax = plt.subplots(figsize=(9, 4.5))
    for i, c in enumerate(s.columns):
        ax.plot(s.index, s[c], marker="o", lw=2, color=CORES[i], label=c)
    titulo = "Ingressantes de graduação por modalidade"
    if {"EAD", "Presencial"} <= set(s.columns):
        virada = s.index[s["EAD"] > s["Presencial"]]
        if len(virada):
            titulo = f"O EAD passou o presencial em ingressantes em {virada[0]} e não voltou atrás"
            ax.axvline(virada[0], color="#999", ls=":", lw=1)
    ax.set(title=titulo, xlabel="Ano", ylabel="Ingressantes (pessoas)")
    ax.yaxis.set_major_formatter(mil)
    ax.legend(frameon=False)
    return salvar(fig, "p2_a1_serie_ingressantes_modalidade")


def a2_mapa(d):
    geo = malha()
    u = d["agg_uf_ano"]
    ano = u.ano.max()
    u = u[u.ano == ano].set_index("co_uf")
    if geo is None:
        return None
    fig, ax = plt.subplots(figsize=(7.5, 7))
    vmin, vmax = u.tx_mat_100mil.min(), u.tx_mat_100mil.max()
    cmap = plt.get_cmap("Blues")
    patches, valores = [], []
    for feat in geo["features"]:
        cod = int(feat["properties"].get("codarea", 0))
        if cod not in u.index:
            continue
        g = feat["geometry"]
        polis = g["coordinates"] if g["type"] == "MultiPolygon" else [g["coordinates"]]
        for poli in polis:
            patches.append(Polygon(np.array(poli[0]), closed=True))
            valores.append(u.loc[cod, "tx_mat_100mil"])
    pc = PatchCollection(patches, cmap=cmap, edgecolor="white", linewidth=0.4)
    pc.set_array(np.array(valores))
    pc.set_clim(vmin, vmax)
    ax.add_collection(pc)
    ax.autoscale_view()
    ax.set_aspect("equal")
    ax.axis("off")
    cb = fig.colorbar(pc, ax=ax, shrink=0.6)
    cb.set_label("Matrículas por 100 mil habitantes")
    topo, base = u.tx_mat_100mil.idxmax(), u.tx_mat_100mil.idxmin()
    ax.set_title(f"Em {ano}, {u.loc[topo, 'sg_uf']} tem {u.loc[topo, 'tx_mat_100mil'] / u.loc[base, 'tx_mat_100mil']:.1f}× "
                 f"mais matrículas por habitante que {u.loc[base, 'sg_uf']}")
    return salvar(fig, "p2_a2_mapa_taxa_uf")


def a3_mudanca_uf(d):
    u = d["agg_uf_ano"]
    a0, a1 = u.ano.min(), u.ano.max()
    p = u[u.ano.isin([a0, a1])].pivot(index="sg_uf", columns="ano", values="tx_mat_100mil").dropna()
    p = p.sort_values(a1)
    fig, ax = plt.subplots(figsize=(8, 7.5))
    ax.hlines(p.index, p[a0], p[a1], color="#bbb", lw=2)
    ax.scatter(p[a0], p.index, color=CORES[1], label=str(a0), zorder=3)
    ax.scatter(p[a1], p.index, color=CORES[0], label=str(a1), zorder=3)
    razao0, razao1 = p[a0].max() / p[a0].min(), p[a1].max() / p[a1].min()
    tend = "diminuiu" if razao1 < razao0 else "aumentou"
    ax.set(title=f"A distância entre a UF com mais e a com menos matrículas por habitante {tend}: "
                 f"{razao0:.1f}× em {a0}, {razao1:.1f}× em {a1}", xlabel="Matrículas por 100 mil habitantes", ylabel="")
    ax.legend(frameon=False, loc="lower right")
    return salvar(fig, "p2_a3_taxa_uf_inicio_fim")


def a4_feminino_area(d):
    if "q09" not in d:
        return None
    q = d["q09"]
    h = q.pivot_table(index="no_cine_area_geral", columns="ano", values="pct_fem")
    h = h.loc[h.iloc[:, -1].sort_values().index]
    fig, ax = plt.subplots(figsize=(10, 5.5))
    im = ax.imshow(h.values, aspect="auto", cmap="PuOr", vmin=0, vmax=100)
    ax.set_xticks(range(h.shape[1]), h.columns, rotation=45)
    ax.set_yticks(range(h.shape[0]), [textwrap.fill(t, 38) for t in h.index], fontsize=8)
    for i in range(h.shape[0]):
        for j in range(h.shape[1]):
            if not np.isnan(h.values[i, j]):
                ax.text(j, i, f"{h.values[i, j]:.0f}", ha="center", va="center", fontsize=7,
                        color="white" if abs(h.values[i, j] - 50) > 30 else "black")
    menor = h.iloc[:, -1].idxmin()
    ax.set_title(f"{menor.split('(')[0].strip()} segue a área com menor participação feminina "
                 f"({h.iloc[:, -1].min():.0f}% em {h.columns[-1]})")
    fig.colorbar(im, ax=ax, label="% de mulheres nas matrículas")
    ax.set_xlabel("Ano")
    return salvar(fig, "p2_a4_feminino_area_ano")


def a5_enade_boxplot(d):
    e = d["agg_enade_curso"].dropna(subset=["nt_ger_media", "ds_rede", "ds_modalidade_enade"])
    e = e[e.ds_rede.isin(["Pública", "Privada"])]
    grupos = [(r, m) for r in ("Pública", "Privada") for m in ("Presencial", "EAD")]
    dados = [e[(e.ds_rede == r) & (e.ds_modalidade_enade == m)].nt_ger_media for r, m in grupos]
    fig, ax = plt.subplots(figsize=(8.5, 4.8))
    bp = ax.boxplot(dados, patch_artist=True, showfliers=False, widths=0.55)
    for patch, cor in zip(bp["boxes"], [CORES[0], CORES[4], CORES[1], CORES[6]]):
        patch.set_facecolor(cor)
        patch.set_alpha(0.85)
    ax.set_xticks(range(1, 5), [f"{r}\n{m}" for r, m in grupos])
    med = {g: x.median() for g, x in zip(grupos, dados) if len(x)}
    if med:
        best, worst = max(med, key=med.get), min(med, key=med.get)
        ax.set_title(f"Cursos da rede {best[0].lower()} {best[1].lower()} têm a maior nota mediana no ENADE "
                     f"({med[best]:.1f} × {med[worst]:.1f} na {worst[0].lower()} {worst[1].lower()})")
    ax.set(ylabel="Nota geral média do curso (0–100)", xlabel="")
    return salvar(fig, "p2_a5_enade_rede_modalidade")


def a6_dispersao(d):
    u = d["agg_uf_ano"]
    ano = u.ano.max()
    u = u[u.ano == ano]
    fig, ax = plt.subplots(figsize=(8, 5.5))
    regioes = sorted(u.no_regiao.unique())
    for i, r in enumerate(regioes):
        s = u[u.no_regiao == r]
        ax.scatter(100 * s.pct_mat_ead, s.tx_mat_100mil, s=60, color=CORES[i], label=r)
        for _, l in s.iterrows():
            ax.annotate(l.sg_uf, (100 * l.pct_mat_ead, l.tx_mat_100mil), fontsize=7, xytext=(3, 3),
                        textcoords="offset points")
    rho = u[["pct_mat_ead", "tx_mat_100mil"]].corr(method="spearman").iloc[0, 1]
    sentido = "mais" if rho > 0 else "menos"
    ax.set(title=f"UFs com mais EAD tendem a ter {sentido} matrículas por habitante (ρ de Spearman = {rho:.2f}, {ano})",
           xlabel="% das matrículas em EAD", ylabel="Matrículas por 100 mil habitantes")
    ax.legend(frameon=False, fontsize=8)
    return salvar(fig, "p2_a6_ead_x_taxa_uf")


def a7_interativo(d):
    import plotly.express as px
    u = d["agg_uf_ano"].sort_values(["ano", "tx_mat_100mil"])
    fig = px.bar(u, x="tx_mat_100mil", y="sg_uf", color="no_regiao", animation_frame="ano", orientation="h",
                 range_x=[0, u.tx_mat_100mil.max() * 1.05], color_discrete_sequence=CORES,
                 labels={"tx_mat_100mil": "Matrículas por 100 mil habitantes", "sg_uf": "UF", "no_regiao": "Região"},
                 title="Matrículas por 100 mil habitantes em cada UF, ano a ano (use o controle de animação)")
    fig.add_annotation(text=FONTE_DADOS, xref="paper", yref="paper", x=0, y=-0.12, showarrow=False, font=dict(size=10))
    fig.update_layout(height=750)
    destino = FIG / "p2_a7_interativo_taxa_uf.html"
    fig.write_html(destino, include_plotlyjs="cdn")
    return destino


# ======================================================================= desempenho
def resultados() -> pd.DataFrame:
    r = pd.read_csv(RAIZ / "benchmarks" / "resultados.csv")
    r["tempo_num"] = pd.to_numeric(r["tempo_s"], errors="coerce")
    return r


def quentes(r: pd.DataFrame) -> pd.DataFrame:
    return r[(r["fria"].astype(str) != "True") & r["tempo_num"].notna()]


def d1_tecnologia_volume(r):
    e = quentes(r[r.experimento == "E1"])
    if e.empty:
        return None
    m = e.groupby(["tecnologia", "fracao_dados"]).agg(med=("tempo_num", "median"), dp=("tempo_num", "std"),
                                                      linhas=("linhas_entrada", "max")).reset_index()
    fig, ax = plt.subplots(figsize=(8.5, 4.8))
    for tec, g in m.groupby("tecnologia"):
        ax.errorbar(g.fracao_dados, g.med, yerr=g.dp.fillna(0), marker="o", capsize=3, lw=2,
                    color=TEC_COR.get(tec), label=tec)
    falhas = r[(r.experimento == "E1") & r.tempo_num.isna()]
    for f in falhas.itertuples():
        ax.annotate(f"{f.tecnologia}: {f.tempo_s}", (float(f.fracao_dados), ax.get_ylim()[1]), fontsize=7, color="#D55E00")
    ult = m[m.fracao_dados == m.fracao_dados.max()].set_index("tecnologia").med
    titulo = f"Com a base inteira, {ult.idxmin()} foi o mais rápido ({ult.min():.1f} s) e {ult.idxmax()} o mais lento ({ult.max():.1f} s)"
    ax.set(yscale="log", title=titulo, xlabel="Fração da base (tabela longa)", ylabel="Tempo (s, escala log)")
    ax.yaxis.set_major_formatter(LOG_FMT)
    ax.yaxis.set_minor_formatter(FuncFormatter(lambda v, _: ""))
    ax.legend(frameon=False)
    return salvar(fig, "p2_d1_tempo_tecnologia_volume", FONTE_BENCH)


def d2_speedup(r):
    e = quentes(r[r.experimento == "E2"])
    if e.empty:
        return None
    m = e.groupby("executores")["tempo_num"].median().sort_index()
    m.index = m.index.astype(int)
    s = m.iloc[0] / m
    fig, ax = plt.subplots(figsize=(7, 4.5))
    ax.plot(s.index, s.values, marker="o", lw=2, color=CORES[0], label="medido")
    ax.plot(s.index, s.index / s.index[0], ls=":", color="#888", label="ideal (linear)")
    ef = s.iloc[-1] / (s.index[-1] / s.index[0])
    ax.set(title=f"Com {s.index[-1]} executores o job ficou {s.iloc[-1]:.1f}× mais rápido "
                 f"(eficiência de {100 * ef:.0f}%)", xlabel="Executores (1 núcleo, 1 GB cada)",
           ylabel=f"Speedup (× {s.index[0]} executor)", xticks=list(s.index))
    ax.legend(frameon=False)
    return salvar(fig, "p2_d2_speedup_executores", FONTE_BENCH)


def d3_tamanho_formato(r):
    linhas = []
    e4 = r[r.experimento == "E4"].dropna(subset=["tamanho_mb"])
    for fmt, rot in (("csv", "CSV latin-1 (Bronze)"), ("parquet", "Parquet zstd (Silver)")):
        x = e4[e4.formato == fmt].tamanho_mb
        if len(x):
            linhas.append((rot, float(x.iloc[0])))
    tam = RAIZ / "reports" / "servico_tamanhos.csv"
    if tam.exists():
        t = pd.read_csv(tam)
        for serv, rot in (("supabase", "PostgreSQL – Supabase (recorte)"), ("mongodb_atlas", "MongoDB Atlas (recorte)")):
            x = t[(t.servico == serv) & (t.tipo == "banco")].bytes_total
            if len(x):
                linhas.append((rot, float(x.iloc[0]) / 2**20))
    if not linhas:
        return None
    df = pd.DataFrame(linhas[::-1], columns=["formato", "mb"])  # barh desenha de baixo para cima
    fig, ax = plt.subplots(figsize=(8, 3.8))
    ax.barh(df.formato, df.mb, color=CORES[:len(df)][::-1])
    for i, v in enumerate(df.mb):
        ax.text(v, i, f" {v:,.0f} MB", va="center", fontsize=9)
    titulo = "Tamanho em disco por formato"
    if len(e4.formato.unique()) == 2:
        red = 100 * (1 - linhas[1][1] / linhas[0][1])
        titulo = f"O Parquet ocupa {red:.0f}% menos que o CSV original da tabela de cursos"
    ax.set(title=titulo, xlabel="Megabytes", ylabel="")
    return salvar(fig, "p2_d3_tamanho_formato", FONTE_BENCH + " Bancos: pg_database_size e dbStats.")


def d4_silver_gold(r):
    e = quentes(r[r.experimento == "E7"])
    if e.empty:
        return None
    m = e.groupby("formato")["tempo_num"].agg(["median", "std"]).reindex(["silver", "gold_estrela", "gold_agregado"]).dropna(subset=["median"])
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.bar(["Silver (larga)", "Gold – estrela", "Gold – agregado"][:len(m)], m["median"], yerr=m["std"].fillna(0),
           color=[CORES[1], CORES[0], CORES[2]][:len(m)], capsize=4)
    rapido = {"silver": "a Silver", "gold_estrela": "a estrela", "gold_agregado": "o agregado da Gold"}[m["median"].idxmin()]
    ax.set(title=f"Para a mesma pergunta (Q01), consultar {rapido} foi o caminho mais rápido",
           ylabel="Tempo da consulta (s)")
    return salvar(fig, "p2_d4_silver_x_gold", FONTE_BENCH)


def d5_bancos(r):
    e = quentes(r[r.experimento == "E9"])
    if e.empty:
        return None
    m = e.groupby(["consulta", "tecnologia"])["tempo_num"].median().unstack()
    fig, ax = plt.subplots(figsize=(10, 4.8))
    largura = 0.8 / len(m.columns)
    for i, tec in enumerate(m.columns):
        ax.bar(np.arange(len(m)) + i * largura, m[tec], width=largura, color=TEC_COR.get(tec), label=tec)
    ax.set_xticks(np.arange(len(m)) + largura * (len(m.columns) - 1) / 2, m.index)
    venc = m.idxmin(axis=1).value_counts()
    ax.set(yscale="log", title=f"{venc.idxmax()} foi o mais rápido em {venc.max()} das {len(m)} consultas (mesmo recorte)",
           ylabel="Tempo no cliente (s, escala log)", xlabel="")
    ax.yaxis.set_major_formatter(LOG_FMT)
    ax.legend(frameon=False)
    return salvar(fig, "p2_d5_spark_supabase_mongodb", FONTE_BENCH + " Inclui a latência de rede (ver E10).")


def d6_otimizacoes(r):
    pares = {"E3": ("Leitura da Bronze", ["csv_explicito_texto", "csv_explicito_tipado", "csv_inferencia"]),
             "E5": ("Filtro por ano", ["parquet_particionado", "parquet_sem_particao"]),
             "E6": ("Join com população", ["broadcast_join", "sort_merge_join"]),
             "E8": ("3 consultas na fato", ["com_cache", "sem_cache"])}
    q = quentes(r)
    presentes = [k for k in pares if not q[q.experimento == k].empty]
    if not presentes:
        return None
    fig, axs = plt.subplots(1, len(presentes), figsize=(3.4 * len(presentes), 3.8))
    axs = np.atleast_1d(axs)
    for ax, k in zip(axs, presentes):
        titulo, ordem = pares[k]
        m = q[q.experimento == k].groupby("formato")["tempo_num"].median().reindex(ordem).dropna()
        ax.bar([o.replace("csv_", "").replace("parquet_", "").replace("_", " ") for o in m.index], m.values,
               color=CORES[:len(m)])
        ganho = m.max() / m.min()
        ax.set_title(f"{k} – {titulo}: {ganho:.1f}× entre\no melhor e o pior", fontsize=9.5)
        ax.set_ylabel("Tempo (s)")
        ax.tick_params(axis="x", labelrotation=20, labelsize=8)
    fig.suptitle("Otimizações do Spark medidas no cluster", fontweight="bold")
    return salvar(fig, "p2_d6_otimizacoes_spark", FONTE_BENCH)


ANALITICAS = [a1_serie, a2_mapa, a3_mudanca_uf, a4_feminino_area, a5_enade_boxplot, a6_dispersao, a7_interativo]
DESEMPENHO = [d1_tecnologia_volume, d2_speedup, d3_tamanho_formato, d4_silver_gold, d5_bancos, d6_otimizacoes]


def main(spark=None) -> list[Path]:
    saidas = []
    d = carregar_gold(spark)
    for fn in ANALITICAS:
        p = fn(d)
        saidas.append(p)
        print(f"  {fn.__name__}: {p.name if p else 'sem dados'}")
    if (RAIZ / "benchmarks" / "resultados.csv").exists():
        r = resultados()
        for fn in DESEMPENHO:
            p = fn(r)
            saidas.append(p)
            print(f"  {fn.__name__}: {p.name if p else 'sem dados'}")
    return [p for p in saidas if p]


if __name__ == "__main__":
    main()
