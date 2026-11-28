"""Cargas de trabalho dos testes de desempenho. Cada execução roda num processo novo
(chamado por benchmarks/executar.py), o que limpa os caches do Spark e do Python entre execuções
e permite medir a memória máxima da execução isoladamente.

    python -m benchmarks.tarefas <tarefa> '<json com parâmetros>'   → imprime uma linha JSON com as métricas
    python -m benchmarks.tarefas preparar '{}'                      → cria os conjuntos de teste
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))
from benchmarks.monitor import Monitor  # noqa: E402

FRACOES = [0.1, 0.25, 0.5, 1.0]
INDICADORES = ("qt_ing", "qt_mat")
LOCAL_BENCH = RAIZ / "data" / "bench"


def caminhos(origem: str) -> dict:
    from spark import comum as K
    base = K.BENCH if origem == "hdfs" else f"file://{LOCAL_BENCH}"
    return {"longo": lambda f: f"{base}/longo_f{int(f * 100):03d}", "chaves": f"{base}/cursos_chaves",
            "sem_particao": f"{base}/longo_sem_particao"}


def _sem_prefixo(c: str) -> str:
    return c.removeprefix("file://")


# ======================================================================= Spark
def sessao(params: dict):
    import os
    from spark import comum as K
    if params.get("tecnologia") == "pyspark_local":
        os.environ["SPARK_MASTER"] = "local[*]"
    extra = {}
    if params.get("broadcast") is False:
        extra["spark.sql.autoBroadcastJoinThreshold"] = "-1"
    return K.sessao(f"bench-{params.get('tarefa')}", executores=params.get("executores"), extra=extra)


def metricas_spark(spark) -> dict:
    """Número de tarefas e volume de shuffle de todos os estágios da aplicação (API REST da Spark UI)."""
    try:
        import requests
        sc = spark.sparkContext
        estagios = requests.get(f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/stages", timeout=15).json()
        feitos = [e for e in estagios if e.get("status") == "COMPLETE"]
        return {"tarefas": sum(e.get("numTasks", 0) for e in feitos),
                "shuffle_mb": round(sum(e.get("shuffleWriteBytes", 0) for e in feitos) / 2**20, 2)}
    except Exception as e:  # noqa: BLE001
        return {"observacao_metricas": f"sem métricas da UI ({type(e).__name__})"}


def agregacao_spark(spark, longo: str, chaves: str):
    from pyspark.sql import functions as F
    l = spark.read.parquet(longo).filter(F.col("indicador").isin(*INDICADORES))
    c = spark.read.parquet(chaves)
    return (l.join(c, "id_linha").groupBy("ano", "co_uf", "tp_modalidade_ensino", "indicador")
             .agg(F.sum("quantidade").alias("q")).collect())


# ======================================================================= tarefas
def t_agregacao(p: dict) -> dict:
    """E1/E2: filtro + join (fato longa × chaves da oferta) + agregação, por tecnologia e fração."""
    tec, f = p["tecnologia"], p["fracao"]
    cam = caminhos("hdfs" if tec == "pyspark_cluster" else "local")
    longo, chaves = cam["longo"](f), cam["chaves"]
    if tec == "pandas":
        import pandas as pd
        with Monitor() as m:
            l = pd.read_parquet(_sem_prefixo(longo), columns=["id_linha", "ano", "indicador", "quantidade"],
                                filters=[("indicador", "in", list(INDICADORES))])
            c = pd.read_parquet(_sem_prefixo(chaves), columns=["id_linha", "co_uf", "tp_modalidade_ensino"])
            r = (l.merge(c, on="id_linha").groupby(["ano", "co_uf", "tp_modalidade_ensino", "indicador"], dropna=False)
                  ["quantidade"].sum())
        return {"tempo_s": m.tempo_s, "memoria_mb": m.pico_mb, "cpu_pct": m.cpu_pct, "linhas_resultado": len(r)}
    if tec == "duckdb":
        import duckdb
        with Monitor() as m:
            r = duckdb.sql(f"""
                select l.ano, c.co_uf, c.tp_modalidade_ensino, l.indicador, sum(l.quantidade)
                from read_parquet('{_sem_prefixo(longo)}/**/*.parquet', hive_partitioning = true) l
                join read_parquet('{_sem_prefixo(chaves)}/*.parquet') c using (id_linha)
                where l.indicador in {INDICADORES} group by all""").fetchall()
        return {"tempo_s": m.tempo_s, "memoria_mb": m.pico_mb, "cpu_pct": m.cpu_pct, "linhas_resultado": len(r)}
    spark = sessao(p)
    with Monitor() as m:
        r = agregacao_spark(spark, longo, chaves)
    return {"tempo_s": m.tempo_s, "memoria_mb": m.pico_mb, "cpu_pct": m.cpu_pct, "linhas_resultado": len(r),
            **metricas_spark(spark)}


def t_leitura_bronze(p: dict) -> dict:
    """E3: leitura da Bronze (CSV latin-1) com schema explícito × inferência, forçada por count()."""
    from spark.silver import ler_bronze
    spark = sessao(p)
    modo = p["modo"]
    with Monitor() as m:
        df = ler_bronze(spark, "censo_cursos", tipado=modo == "explicito_tipado", inferir=modo == "inferencia")
        n = df.count()
    return {"tempo_s": m.tempo_s, "memoria_mb": m.pico_mb, "cpu_pct": m.cpu_pct, "linhas_resultado": n,
            **metricas_spark(spark)}


def t_formato(p: dict) -> dict:
    """E4: a mesma consulta (matrículas por ano) lendo a Bronze em CSV × a Silver em Parquet."""
    from pyspark.sql import functions as F
    from spark import comum as K
    from spark.silver import ler_bronze
    spark = sessao(p)
    with Monitor() as m:
        if p["formato"] == "csv":
            df = ler_bronze(spark, "censo_cursos").groupBy("NU_ANO_CENSO").agg(
                F.sum(F.expr("try_cast(QT_MAT as int)")).alias("q"))
        else:
            df = spark.read.parquet(f"{K.SILVER}/censo_cursos").groupBy("ano").agg(F.sum("qt_mat").alias("q"))
        r = df.collect()
    tam = sum(K.tamanho(f"{K.BRONZE}/censo_cursos/{x}") for x in [""]) if p["formato"] == "csv" \
        else K.tamanho(f"{K.SILVER}/censo_cursos")
    return {"tempo_s": m.tempo_s, "memoria_mb": m.pico_mb, "cpu_pct": m.cpu_pct, "linhas_resultado": len(r),
            "tamanho_mb": round(tam / 2**20, 2), **metricas_spark(spark)}


def t_particao(p: dict) -> dict:
    """E5: filtro por ano na tabela longa particionada por ano × sem partição (partition pruning)."""
    from pyspark.sql import functions as F
    from spark import comum as K
    spark = sessao(p)
    cam = caminhos("hdfs" if spark.sparkContext.master.startswith("yarn") else "local")
    origem = cam["longo"](1.0) if p["particionado"] else cam["sem_particao"]
    with Monitor() as m:
        n = spark.read.parquet(origem).filter(F.col("ano") == p.get("ano", 2023)).agg(F.sum("quantidade")).collect()
    return {"tempo_s": m.tempo_s, "memoria_mb": m.pico_mb, "cpu_pct": m.cpu_pct, "linhas_resultado": len(n),
            "tamanho_mb": round(K.tamanho(origem) / 2**20, 2), **metricas_spark(spark)}


def t_join(p: dict) -> dict:
    """E6: Silver de cursos × população (tabela pequena) com broadcast join × sort-merge join."""
    from pyspark.sql import functions as F
    from spark import comum as K
    spark = sessao(p)
    with Monitor() as m:
        c = spark.read.parquet(f"{K.SILVER}/censo_cursos").filter("fl_conta_alunos")
        pop = spark.read.parquet(f"{K.SILVER}/populacao_uf")
        pop = F.broadcast(pop) if p["broadcast"] else pop
        r = (c.join(pop, ["co_uf", "ano"]).groupBy("ano", "co_uf")
              .agg((F.sum("qt_mat") * 1e5 / F.first("populacao")).alias("tx")).collect())
    return {"tempo_s": m.tempo_s, "memoria_mb": m.pico_mb, "cpu_pct": m.cpu_pct, "linhas_resultado": len(r),
            **metricas_spark(spark)}


def t_camada(p: dict) -> dict:
    """E7: a mesma pergunta (Q01: ingressantes e matrículas por ano × modalidade) na Silver, na estrela e no agregado."""
    from spark import comum as K
    from spark.gold import registrar_catalogo
    from warehouse.consultas import carregar, renderizar
    spark = sessao(p)
    registrar_catalogo(spark)
    sql = {"silver": f"""select ano, ds_modalidade_ensino, sum(qt_ing) as qt_ing, sum(qt_mat) as qt_mat
                         from parquet.`{K.SILVER}/censo_cursos` where fl_conta_alunos group by 1, 2""",
           "gold_estrela": renderizar(carregar()["Q01"]["sql"], "completo"),
           "gold_agregado": """select ano, ds_modalidade_ensino, sum(qt_ing) as qt_ing, sum(qt_mat) as qt_mat
                               from dw.agg_brasil_ano group by 1, 2"""}[p["camada"]]
    with Monitor() as m:
        r = spark.sql(sql).collect()
    return {"tempo_s": m.tempo_s, "memoria_mb": m.pico_mb, "cpu_pct": m.cpu_pct, "linhas_resultado": len(r),
            **metricas_spark(spark)}


def t_cache(p: dict) -> dict:
    """E8: três consultas seguidas sobre a fato com e sem cache()."""
    from spark.gold import registrar_catalogo
    from warehouse.consultas import carregar, renderizar
    spark = sessao(p)
    registrar_catalogo(spark)
    if p["cache"]:
        spark.sql("cache table dw.fato_indicadores")
    with Monitor() as m:
        n = sum(len(spark.sql(renderizar(carregar()[q]["sql"], "completo")).collect()) for q in ("Q01", "Q04", "Q05"))
    return {"tempo_s": m.tempo_s, "memoria_mb": m.pico_mb, "cpu_pct": m.cpu_pct, "linhas_resultado": n,
            **metricas_spark(spark)}


def preparar(p: dict) -> dict:
    """Cria os conjuntos dos testes: amostras da tabela longa (frações), cópia sem partição e chaves."""
    from spark import comum as K
    spark = K.sessao("bench-preparar")
    longo = spark.read.parquet(f"{K.SILVER}/censo_indicadores")
    chaves = spark.read.parquet(f"{K.SILVER}/censo_cursos").select("id_linha", "co_uf", "tp_modalidade_ensino")
    contagens = {}
    for base in {K.BENCH, f"file://{LOCAL_BENCH}"}:
        for f in FRACOES:
            df = longo if f == 1.0 else longo.sample(fraction=f, seed=42)
            destino = caminhos("hdfs" if base == K.BENCH else "local")["longo"](f)
            df.write.mode("overwrite").partitionBy("ano").parquet(destino)
            contagens[str(f)] = spark.read.parquet(destino).count()
        chaves.write.mode("overwrite").parquet(f"{base}/cursos_chaves")
        longo.write.mode("overwrite").parquet(f"{base}/longo_sem_particao")
    LOCAL_BENCH.mkdir(parents=True, exist_ok=True)
    (LOCAL_BENCH / "_contagens.json").write_text(json.dumps(contagens))
    return {"contagens": contagens}


TAREFAS = {"agregacao": t_agregacao, "leitura_bronze": t_leitura_bronze, "formato": t_formato,
           "particao": t_particao, "join": t_join, "camada": t_camada, "cache": t_cache, "preparar": preparar}

if __name__ == "__main__":
    tarefa, params = sys.argv[1], json.loads(sys.argv[2] if len(sys.argv) > 2 else "{}")
    params["tarefa"] = tarefa
    saida = TAREFAS[tarefa](params)
    print("@@RESULTADO@@" + json.dumps({k: (round(v, 4) if isinstance(v, float) else v) for k, v in saida.items()}))
