"""Validação da Parte 2 contra a Parte 1 (os números devem bater).

1. Silver: contagem de linhas por partição e nulos por coluna       → reports/silver_qualidade.csv
2. Silver Spark × Silver DuckDB (Parte 1): linhas, somas de cada QT_* e flags por ano
                                                                    → reports/validacao_silver.csv
3. Log de limpeza Spark × Parte 1: linhas afetadas por decisão     → reports/validacao_log.csv
4. Gold: agregados Spark × gold da Parte 1 (data/gold/*.parquet)    → reports/validacao_gold.csv
   (nos agregados do ENADE, rede e área vêm do Censo por curso-ano; se um curso declarar atributos
   diferentes em ofertas distintas, a Parte 1 usa any_value do DuckDB — escolha arbitrária — e a
   Parte 2 usa o primeiro valor não nulo; os totais por ano são iguais nos dois casos)
5. Esquema estrela × agregados: somas da fato por ano e indicador  → reports/validacao_estrela.csv

Uso:  python -m spark.validar
"""
from __future__ import annotations

import sys
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from spark import comum as K  # noqa: E402

PARTE1_SILVER = K.RAIZ / "data" / "silver"
PARTE1_GOLD = K.RAIZ / "data" / "gold"
PARTE1_LOG = K.REPORTS / "log_limpeza.csv"
TOL = 1e-6


def _status(df: pd.DataFrame, a: str, b: str) -> pd.DataFrame:
    x, y = pd.to_numeric(df[a], errors="coerce"), pd.to_numeric(df[b], errors="coerce")
    df["diferenca"] = x - y
    iguais = np.isclose(x.fillna(-1e18), y.fillna(-1e18), rtol=TOL, atol=1e-6)
    df["ok"] = iguais
    return df


def qualidade_silver(spark) -> pd.DataFrame:
    linhas = []
    for t in ("censo_cursos", "censo_indicadores", "enade_desempenho"):
        df = spark.read.parquet(f"{K.SILVER}/{t}")
        n = df.groupBy("ano").count().toPandas()
        for r in n.itertuples():
            linhas.append({"tabela": t, "metrica": "linhas_particao", "particao": f"ano={r.ano}", "valor": r.count})
        nulos = df.select([F.sum(F.col(c).isNull().cast("long")).alias(c) for c in df.columns]).first().asDict()
        total = n["count"].sum()
        for c, v in nulos.items():
            linhas.append({"tabela": t, "metrica": "pct_nulos", "particao": c, "valor": round(100 * v / total, 4)})
    out = pd.DataFrame(linhas)
    out.to_csv(K.REPORTS / "silver_qualidade.csv", index=False)
    return out


def comparar_silver(spark) -> pd.DataFrame | None:
    if not (PARTE1_SILVER / "censo_cursos").exists():
        print("  silver da Parte 1 não encontrada em data/silver — pulando comparação")
        return None
    s = spark.read.parquet(f"{K.SILVER}/censo_cursos")
    num = [c for c, t in s.dtypes if c.startswith("qt_")]
    flags = [c for c in s.columns if c.startswith("fl_")]
    aggs = [F.count(F.lit(1)).alias("linhas")] + [F.sum(c).cast("long").alias(c) for c in num] \
        + [F.sum(F.col(c).cast("int")).alias(c) for c in flags]
    sp = s.groupBy("ano").agg(*aggs).toPandas().melt(id_vars="ano", var_name="metrica", value_name="spark")
    sel = ", ".join(["count(*) as linhas"] + [f"sum({c})::bigint as {c}" for c in num]
                    + [f"sum({c}::int) as {c}" for c in flags])
    p1 = duckdb.sql(f"select ano::int as ano, {sel} from read_parquet('{PARTE1_SILVER}/censo_cursos/*/*.parquet', "
                    "hive_partitioning=true) group by 1").df().melt(id_vars="ano", var_name="metrica",
                                                                   value_name="parte1")
    sp["ano"] = sp["ano"].astype(int)
    df = _status(sp.merge(p1, on=["ano", "metrica"], how="outer"), "spark", "parte1")
    df.to_csv(K.REPORTS / "validacao_silver.csv", index=False)
    return df


def comparar_log() -> pd.DataFrame | None:
    spark_log = K.REPORTS / "log_limpeza_spark.csv"
    if not (PARTE1_LOG.exists() and spark_log.exists()):
        return None
    a = pd.read_csv(PARTE1_LOG)[["etapa", "tabela", "problema", "linhas_afetadas"]]
    b = pd.read_csv(spark_log)[["etapa", "tabela", "problema", "linhas_afetadas"]]
    b = b[b.etapa != "parte2"]  # decisões novas da Parte 2 (formato longo) não existem na Parte 1
    df = a.merge(b, on=["etapa", "tabela", "problema"], how="outer", suffixes=("_parte1", "_spark"))
    df = _status(df, "linhas_afetadas_spark", "linhas_afetadas_parte1")
    df.to_csv(K.REPORTS / "validacao_log.csv", index=False)
    return df


PARES_GOLD = {  # agregado da Parte 2 -> (arquivo da Parte 1, chaves)
    "agg_brasil_ano": ("serie_brasil", ["ano", "ds_modalidade_ensino", "ds_rede"]),
    "agg_uf_ano": ("uf_ano", ["ano", "co_uf"]),
    "agg_perfil_ingressantes": ("perfil_ingressantes", ["ano", "ds_rede", "ds_modalidade_ensino"]),
    "agg_area_ano": ("area_ano", ["ano", "no_cine_area_geral", "ds_modalidade_ensino"]),
    "agg_enade_resumo": ("enade_resumo", ["ano", "ds_rede", "ds_modalidade_enade", "no_cine_area_geral"]),
    "agg_enade_curso": ("enade_curso", ["ano", "co_curso"]),
}


def comparar_gold(spark) -> pd.DataFrame | None:
    linhas = []
    for agg, (arq, chaves) in PARES_GOLD.items():
        p1_path = PARTE1_GOLD / f"{arq}.parquet"
        if not p1_path.exists() or not K.existe(f"{K.GOLD}/{agg}"):
            continue
        p1 = pd.read_parquet(p1_path)
        p2 = spark.read.parquet(f"{K.GOLD}/{agg}").toPandas()
        comuns = [c for c in p1.columns if c in p2.columns and c not in chaves
                  and pd.api.types.is_numeric_dtype(p1[c]) and pd.api.types.is_numeric_dtype(p2[c])]
        for df in (p1, p2):
            for k in chaves:
                df[k] = df[k].astype(str)
        m = p1.merge(p2, on=chaves, how="outer", suffixes=("_parte1", "_spark"), indicator=True)
        linhas.append({"agregado": agg, "coluna": "_linhas", "parte1": len(p1), "spark": len(p2),
                       "linhas_so_em_um_lado": int((m["_merge"] != "both").sum())})
        for c in comuns:
            x, y = m[f"{c}_spark"], m[f"{c}_parte1"]
            ok = np.isclose(pd.to_numeric(x, errors="coerce").fillna(-1e18),
                            pd.to_numeric(y, errors="coerce").fillna(-1e18), rtol=1e-6, atol=1e-6)
            linhas.append({"agregado": agg, "coluna": c, "parte1": pd.to_numeric(y, errors="coerce").sum(),
                           "spark": pd.to_numeric(x, errors="coerce").sum(), "linhas_divergentes": int((~ok).sum())})
    if not linhas:
        print("  gold da Parte 1 não encontrada em data/gold — pulando comparação")
        return None
    df = pd.DataFrame(linhas)
    df["ok"] = df.get("linhas_divergentes", 0).fillna(0).eq(0) & df.get("linhas_so_em_um_lado", 0).fillna(0).eq(0)
    df.to_csv(K.REPORTS / "validacao_gold.csv", index=False)
    return df


def comparar_estrela(spark) -> pd.DataFrame:
    """A fato (formato longo) tem de reproduzir os totais dos agregados calculados da Silver larga."""
    fato = spark.read.parquet(f"{K.GOLD}/fato_indicadores")
    ind = spark.read.parquet(f"{K.GOLD}/dim_indicador")
    estrela = (fato.join(F.broadcast(ind), "sk_indicador")
                   .filter(F.col("codigo").isin("qt_ing", "qt_mat", "qt_conc", "qt_vg_total", "qt_inscrito_total"))
                   .groupBy("ano", "codigo").agg(F.sum("quantidade").cast("long").alias("estrela")).toPandas())
    agg = spark.read.parquet(f"{K.GOLD}/agg_brasil_ano").groupBy("ano").agg(
        *[F.sum(c).cast("long").alias(k) for k, c in {"qt_ing": "qt_ing", "qt_mat": "qt_mat", "qt_conc": "qt_conc",
                                                      "qt_vg_total": "qt_vagas",
                                                      "qt_inscrito_total": "qt_inscritos"}.items()]
    ).toPandas().melt(id_vars="ano", var_name="codigo", value_name="agregado")
    estrela["ano"] = estrela["ano"].astype(int)
    agg["ano"] = agg["ano"].astype(int)
    df = _status(estrela.merge(agg, on=["ano", "codigo"], how="outer"), "estrela", "agregado")
    df.to_csv(K.REPORTS / "validacao_estrela.csv", index=False)
    return df


def main() -> int:
    spark = K.sessao("validar")
    falhas = 0
    print("[1] qualidade da silver")
    qualidade_silver(spark)
    for nome, fn in [("[2] silver Spark × Parte 1", lambda: comparar_silver(spark)),
                     ("[3] log de limpeza", comparar_log),
                     ("[4] gold Spark × Parte 1", lambda: comparar_gold(spark)),
                     ("[5] estrela × agregados", lambda: comparar_estrela(spark))]:
        print(nome)
        df = fn()
        if df is None:
            continue
        ruins = df[~df["ok"]]
        falhas += len(ruins)
        print(f"  {len(df) - len(ruins)}/{len(df)} verificações batem")
        if len(ruins):
            print(ruins.head(15).to_string(index=False))
    print("\nTudo bate." if falhas == 0 else f"\n{falhas} verificações divergentes (ver reports/validacao_*.csv)")
    return 0 if falhas == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
