"""As 10 consultas analíticas: leitura do arquivo SQL, execução no Spark SQL e geração da versão Supabase.

    python -m warehouse.consultas                 # roda as 10 no Spark sobre a Gold completa e o recorte
    python -m warehouse.consultas --supabase      # (re)gera supabase/consultas.sql

Resultados: reports/consultas/<Qxx>_spark_completo.csv e <Qxx>_spark_recorte.csv
"""
from __future__ import annotations

import argparse
import re
import sys
import time
from pathlib import Path

import pandas as pd

RAIZ = Path(__file__).resolve().parents[1]
ARQUIVO = RAIZ / "warehouse" / "consultas.sql"
SAIDA = RAIZ / "reports" / "consultas"

TABELAS = {
    "completo": {"fato": "dw.fato_indicadores", "fato_enade": "dw.fato_enade"},
    "recorte": {"fato": "dw.fato_indicadores_recorte", "fato_enade": "dw.fato_enade_recorte"},
    "supabase": {"fato": "dw.fato_indicadores", "fato_enade": "dw.fato_enade"},  # no Supabase só existe o recorte
}
# chaves (colunas de agrupamento) de cada consulta, usadas para comparar resultados entre bancos
CHAVES = {"Q01": ["ano", "ds_modalidade_ensino"], "Q02": ["ano", "sg_uf"], "Q03": ["ano"], "Q04": ["ano"],
          "Q05": ["ano", "ds_modalidade_ensino"], "Q06": ["ano", "ds_rede", "ds_modalidade_enade"],
          "Q07": ["area"], "Q08": ["ano", "ds_rede", "ds_modalidade_ensino"], "Q09": ["ano", "no_cine_area_geral"],
          "Q10": ["ano", "no_regiao"]}


def carregar() -> dict[str, dict]:
    texto = ARQUIVO.read_text(encoding="utf-8")
    consultas = {}
    for bloco in re.split(r"(?m)^-- name: ", texto)[1:]:
        nome, resto = bloco.split("\n", 1)
        titulo = re.search(r"(?m)^-- titulo: (.*)$", resto).group(1).strip()
        sql = "\n".join(l for l in resto.splitlines() if not l.startswith("--")).strip().rstrip(";")
        consultas[nome.strip()] = {"titulo": titulo, "sql": sql}
    return consultas


def renderizar(sql: str, alvo: str) -> str:
    return sql.format(**TABELAS[alvo])


def executar_spark(spark, nome: str, alvo: str = "recorte") -> tuple[pd.DataFrame, float]:
    sql = renderizar(carregar()[nome]["sql"], alvo)
    t0 = time.perf_counter()
    df = spark.sql(sql).toPandas()
    return df, time.perf_counter() - t0


def gerar_supabase() -> Path:
    destino = RAIZ / "supabase" / "consultas.sql"
    partes = ["-- 10 consultas analíticas portadas para o PostgreSQL (Supabase), esquema dw.",
              "-- Gerado a partir de warehouse/consultas.sql por: python -m warehouse.consultas --supabase",
              "-- O SQL é o mesmo do Spark SQL: FILTER, CTEs e funções de janela são padrão nos dois motores.",
              "-- No Supabase, dw.fato_indicadores e dw.fato_enade contêm o recorte descrito no relatório.", ""]
    for nome, q in carregar().items():
        partes += [f"-- name: {nome}", f"-- titulo: {q['titulo']}", renderizar(q["sql"], "supabase") + ";", ""]
    destino.write_text("\n".join(partes), encoding="utf-8")
    return destino


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--supabase", action="store_true")
    a = ap.parse_args(argv)
    if a.supabase:
        print(f"gerado {gerar_supabase()}")
        return 0
    sys.path.insert(0, str(RAIZ))
    from spark import comum as K
    from spark.gold import registrar_catalogo
    spark = K.sessao("consultas")
    registrar_catalogo(spark)
    SAIDA.mkdir(parents=True, exist_ok=True)
    for nome, q in carregar().items():
        for alvo in ("completo", "recorte"):
            df, dt = executar_spark(spark, nome, alvo)
            df.to_csv(SAIDA / f"{nome}_spark_{alvo}.csv", index=False)
            print(f"{nome} [{alvo}] {len(df)} linhas em {dt:.2f}s — {q['titulo']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
