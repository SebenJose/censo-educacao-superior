"""Etapa 3 da Parte 2 – data warehouse na camada Gold (Silver → esquema estrela + agregados).

Processo de negócio: o fluxo de estudantes na graduação (oferta de vagas, ingresso, matrícula,
conclusão e situação do vínculo), declarado anualmente pelas IES ao Censo da Educação Superior.

Granularidade da fato principal (fato_indicadores): uma linha por oferta de curso (curso × local de
oferta × dimensão geográfica) × ano × indicador. Ex.: "matrículas femininas do curso 12345 em
Santa Helena/PR em 2023 = 41".

Esquema estrela (constelação com uma segunda fato que compartilha as dimensões):
    dim_tempo ─┐
    dim_local ─┼─ fato_indicadores (quantidade)          ← 5 dimensões
    dim_curso ─┤
    dim_ies ───┤
    dim_indicador
    dim_tempo, dim_local, dim_curso, dim_ies ─ fato_enade (notas de cada inscrito)

Saídas em <DATALAKE>/gold/ (Parquet) e no catálogo Spark (banco `dw`):
    dim_tempo, dim_local, dim_curso, dim_ies, dim_indicador, ref_populacao_uf
    fato_indicadores (ano=…), fato_enade (ano=…)
    agg_brasil_ano, agg_uf_ano, agg_perfil_ingressantes, agg_area_ano, agg_enade_resumo,
    agg_enade_curso, agg_painel
    fato_indicadores_recorte, fato_enade_recorte   (recorte da camada de serviço)

Uso:  python -m spark.gold
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from spark import comum as K  # noqa: E402
from spark.comum import C  # noqa: E402
from spark.silver import INDICADORES_ALUNOS, INDICADORES_OFERTA  # noqa: E402

# Recorte da camada de serviço (Supabase/MongoDB): mesmo critério nos dois bancos.
# Amostra determinística de cursos: pmod(xxhash64(co_curso), 10000) < limiar, com o limiar
# escolhido para que a fato recortada tenha ~RECORTE_LINHAS_ALVO linhas. Com a chave primária e os
# índices nas 5 chaves estrangeiras, 1,2 milhão de linhas ocupam ≈ 230 MB no Postgres, o que deixa
# folga para as dimensões completas e os agregados dentro da meta de ~400 MB por serviço.
RECORTE_LINHAS_ALVO = int(os.environ.get("RECORTE_LINHAS_ALVO", 1_200_000))

ATRIB_CURSO = ["co_curso", "no_curso", "co_cine_rotulo", "no_cine_rotulo", "co_cine_area_geral",
               "no_cine_area_geral", "co_cine_area_especifica", "no_cine_area_especifica",
               "tp_grau_academico", "ds_grau_academico", "tp_modalidade_ensino", "ds_modalidade_ensino",
               "in_gratuito"]
ATRIB_IES = ["co_ies", "tp_categoria_administrativa", "ds_categoria_administrativa", "tp_rede", "ds_rede",
             "tp_organizacao_academica", "ds_organizacao_academica"]


def chave_natural(cols: list[str]):
    """Hash estável de uma combinação de atributos (nulos incluídos) para ligar fato ↔ dimensão."""
    return F.xxhash64(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("∅")) for c in cols]))


def tipo_local():
    return (F.when(F.col("co_municipio").isNotNull(), "Município")
             .when(F.col("tp_dimensao") == 3, "EAD – nível Brasil")
             .when(F.col("tp_dimensao") == 4, "Exterior")
             .when(F.col("co_uf").isNotNull(), "UF sem município")
             .otherwise("Não informado"))


NK_LOCAL = ["tipo_local", "co_municipio", "co_uf"]


# ======================================================================= dimensões
def dim_tempo(spark: SparkSession, anos: list[int]) -> DataFrame:
    linhas = [(i + 1, a, ("2009–2012" if a <= 2012 else "2013–2016" if a <= 2016 else "2017–2020" if a <= 2020
                          else "2021–2024"), a in (2020, 2021), a in (2010, 2022), a in C.ANOS_ENADE)
              for i, a in enumerate(sorted(anos))]
    return (spark.createDataFrame(linhas, "sk_tempo smallint, ano smallint, quadrienio string, fl_pandemia boolean, "
                                          "fl_censo_demografico boolean, fl_ano_enade boolean")
            .withColumn("dt_inicio_ano", F.make_date("ano", F.lit(1), F.lit(1))))


def dim_local(cursos: DataFrame, mun: DataFrame) -> DataFrame:
    ufs = cursos.sparkSession.createDataFrame(
        [(k, v[0], v[1], v[2]) for k, v in C.UFS.items()], "co_uf int, sg_uf string, no_uf string, no_regiao string")
    inep = (cursos.withColumn("tipo_local", tipo_local())
                  .withColumn("co_uf", F.when(F.col("tipo_local").isin("Município", "UF sem município"),
                                              F.col("co_uf").cast("int")))
                  .groupBy(*NK_LOCAL).agg(F.max(F.col("in_capital").cast("int")).alias("in_capital"),
                                          F.first("no_municipio", ignorenulls=True).alias("no_municipio_inep")))
    ibge = mun.select(F.lit("Município").alias("tipo_local"), F.col("co_municipio").cast("int"),
                      F.col("co_uf").cast("int"), F.col("no_municipio").alias("no_municipio_ibge"))
    especiais = cursos.sparkSession.createDataFrame(
        [("EAD – nível Brasil", None, None), ("Exterior", None, None), ("Não informado", None, None)],
        "tipo_local string, co_municipio int, co_uf int")
    base = (inep.join(ibge, NK_LOCAL, "full").unionByName(especiais, allowMissingColumns=True)
                .dropDuplicates(NK_LOCAL)
                .join(F.broadcast(ufs), "co_uf", "left"))
    w = Window.orderBy("tipo_local", "co_uf", "co_municipio")
    return base.select(
        F.row_number().over(w).cast("int").alias("sk_local"),
        "tipo_local", "co_municipio",
        F.coalesce("no_municipio_ibge", "no_municipio_inep",
                   F.when(F.col("tipo_local") != "Município", F.col("tipo_local"))).alias("no_municipio"),
        (F.coalesce("in_capital", F.lit(0)) == 1).alias("in_capital"),
        "co_uf",
        F.coalesce("sg_uf", F.when(F.col("tipo_local") == "Exterior", "EX").otherwise("NI")).alias("sg_uf"),
        F.coalesce("no_uf", F.when(F.col("tipo_local") == "Exterior", "Exterior").otherwise("Não informado")).alias("no_uf"),
        F.coalesce("no_regiao", F.when(F.col("tipo_local") == "Exterior", "Exterior").otherwise("Não informado")).alias("no_regiao"),
        F.col("no_municipio_ibge").isNotNull().alias("fl_municipio_ibge"),
    ).withColumn("nk", chave_natural(NK_LOCAL))


def dim_versionada(cursos: DataFrame, atributos: list[str], sk: str, chave: str) -> DataFrame:
    """Dimensão com uma linha por combinação de atributos (versões ao longo dos anos — SCD tipo 2
    simplificado, com ano_inicio/ano_fim) e uma linha -1 para 'não encontrado'."""
    versoes = (cursos.withColumn("nk", chave_natural(atributos))
                     .groupBy("nk", *atributos).agg(F.min("ano").alias("ano_inicio"), F.max("ano").alias("ano_fim")))
    w = Window.orderBy(chave, "ano_inicio", "nk")
    dim = versoes.withColumn(sk, F.row_number().over(w).cast("int"))
    desconhecido = {c: None for c in atributos}
    desconhecido.update({sk: -1, "nk": None, "ano_inicio": None, "ano_fim": None})
    for c in atributos:
        if c.startswith(("ds_", "no_")):
            desconhecido[c] = "Não casou com o Censo"
    linha = cursos.sparkSession.range(1).select(
        *[F.lit(desconhecido[f.name]).cast(f.dataType).alias(f.name) for f in dim.schema.fields])
    return dim.unionByName(linha).select(sk, *atributos, "ano_inicio", "ano_fim", "nk")


PERFIS = {
    "": ("Total", "Total"),
    "fem": ("Sexo", "Feminino"), "masc": ("Sexo", "Masculino"),
    "diurno": ("Turno", "Diurno"), "noturno": ("Turno", "Noturno"),
    "0_17": ("Faixa etária", "Até 17"), "18_24": ("Faixa etária", "18 a 24"), "25_29": ("Faixa etária", "25 a 29"),
    "30_34": ("Faixa etária", "30 a 34"), "35_39": ("Faixa etária", "35 a 39"), "40_49": ("Faixa etária", "40 a 49"),
    "50_59": ("Faixa etária", "50 a 59"), "60_mais": ("Faixa etária", "60 ou mais"),
    "branca": ("Cor/raça", "Branca"), "preta": ("Cor/raça", "Preta"), "parda": ("Cor/raça", "Parda"),
    "amarela": ("Cor/raça", "Amarela"), "indigena": ("Cor/raça", "Indígena"), "cornd": ("Cor/raça", "Não declarada"),
    "enem": ("Forma de ingresso", "ENEM"), "vestibular": ("Forma de ingresso", "Vestibular"),
    "fies": ("Programa", "FIES"), "prounii": ("Programa", "PROUNI integral"), "prounip": ("Programa", "PROUNI parcial"),
    "reserva_vaga": ("Reserva de vagas", "Reserva de vagas"),
    "procescpublica": ("Escola de origem", "Pública"), "procescprivada": ("Escola de origem", "Privada"),
    "deficiente": ("Deficiência", "Estudante com deficiência"),
    "trancada": ("Situação", "Trancada"), "desvinculado": ("Situação", "Desvinculado"),
    "transferido": ("Situação", "Transferido"), "falecido": ("Situação", "Falecido"),
}
FLUXOS = {"qt_ing": ("Ingressantes", "fluxo"), "qt_mat": ("Matrículas", "estoque"),
          "qt_conc": ("Concluintes", "fluxo"), "qt_sit": ("Situação do vínculo", "estoque"),
          "qt_vg": ("Vagas", "fluxo"), "qt_inscrito": ("Inscritos", "fluxo")}
PERFIS_EXAUSTIVOS = {"Total", "Sexo", "Turno", "Faixa etária", "Cor/raça"}


def dim_indicador(spark: SparkSession) -> DataFrame:
    linhas = []
    for i, cod in enumerate(INDICADORES_ALUNOS + INDICADORES_OFERTA, start=1):
        prefixo = next(p for p in sorted(FLUXOS, key=len, reverse=True) if cod.startswith(p))
        fluxo, natureza = FLUXOS[prefixo]
        sufixo = cod[len(prefixo):].lstrip("_")
        if sufixo == "total":
            sufixo = ""
        tipo, cat = PERFIS[sufixo]
        if prefixo == "qt_sit":
            fluxo = "Situação do vínculo"
        linhas.append((i, cod, fluxo, tipo, cat, natureza, tipo in PERFIS_EXAUSTIVOS,
                       f"{fluxo} – {cat}" if tipo != "Total" else f"{fluxo} – total"))
    return spark.createDataFrame(linhas, "sk_indicador smallint, codigo string, fluxo string, tipo_perfil string, "
                                         "categoria string, natureza string, fl_perfil_exaustivo boolean, descricao string")


# ======================================================================= fatos
def mapear_oferta(cursos: DataFrame, d_tempo, d_local, d_curso, d_ies) -> DataFrame:
    """id_linha (oferta × ano) → chaves substitutas das 4 dimensões."""
    c = (cursos.withColumn("tipo_local", tipo_local())
               .withColumn("co_uf", F.when(F.col("tipo_local").isin("Município", "UF sem município"),
                                           F.col("co_uf").cast("int")))
               .withColumn("co_municipio", F.col("co_municipio").cast("int"))
               .withColumn("nk_local", chave_natural(NK_LOCAL))
               .withColumn("nk_curso", chave_natural(ATRIB_CURSO))
               .withColumn("nk_ies", chave_natural(ATRIB_IES)))
    return (c.join(F.broadcast(d_tempo.select("sk_tempo", "ano")), "ano")
             .join(F.broadcast(d_local.select("sk_local", F.col("nk").alias("nk_local"))), "nk_local")
             .join(d_curso.select("sk_curso", F.col("nk").alias("nk_curso")), "nk_curso")
             .join(F.broadcast(d_ies.select("sk_ies", F.col("nk").alias("nk_ies"))), "nk_ies")
             .select("id_linha", "ano", "co_curso", "sk_tempo", "sk_local", "sk_curso", "sk_ies"))


def fato_indicadores(longo: DataFrame, oferta: DataFrame, d_ind: DataFrame) -> DataFrame:
    return (longo.join(oferta.drop("ano", "co_curso"), "id_linha")
                 .join(F.broadcast(d_ind.select("sk_indicador", F.col("codigo").alias("indicador"))), "indicador")
                 .select(F.col("id_linha").alias("id_oferta"), "sk_tempo", "sk_local", "sk_curso", "sk_ies",
                         "sk_indicador", F.col("quantidade").cast("int"), F.col("ano").cast("smallint")))


def fato_enade(enade: DataFrame, oferta: DataFrame, d_tempo, d_local) -> DataFrame:
    # curso-ano → (sk_curso, sk_ies): escolha determinística (menor chave) quando o curso tem várias ofertas
    curso_ano = oferta.groupBy("ano", "co_curso").agg(F.min("sk_curso").alias("sk_curso"), F.min("sk_ies").alias("sk_ies"))
    mun = d_local.filter("tipo_local = 'Município' and fl_municipio_ibge").select(
        "sk_local", F.col("co_municipio").alias("co_munic_curso"))
    nao_inf = d_local.filter("tipo_local = 'Não informado'").select("sk_local").first()[0]
    return (enade.join(F.broadcast(d_tempo.select("sk_tempo", "ano")), "ano")
                 .join(curso_ano, ["ano", "co_curso"], "left")
                 .join(F.broadcast(mun), "co_munic_curso", "left")
                 .select("sk_tempo", F.coalesce("sk_local", F.lit(nao_inf)).alias("sk_local"),
                         F.coalesce("sk_curso", F.lit(-1)).alias("sk_curso"),
                         F.coalesce("sk_ies", F.lit(-1)).alias("sk_ies"),
                         "co_curso", "co_grupo", "ds_modalidade_enade", "ds_presenca",
                         (F.col("tp_pres") == 555).alias("fl_presente"), "fl_nota_valida",
                         "nt_ger", "nt_fg", "nt_ce", F.col("ano").cast("smallint")))


# ======================================================================= agregados (Spark SQL)
# Mesmas regras de soma e mesmas definições da gold da Parte 1 (src/gold.py), para conferência.
ALUNOS = "fl_conta_alunos"
VAGAS = "(tp_dimensao = 1 or tp_dimensao = 3)"
AGREGADOS = {
    "agg_brasil_ano": f"""
        select ano, ds_modalidade_ensino, ds_rede,
               count(distinct co_curso) filter (where {ALUNOS} or tp_dimensao = 3) as n_cursos,
               sum(qt_vg_total) filter (where {VAGAS}) as qt_vagas,
               sum(qt_inscrito_total) filter (where {VAGAS}) as qt_inscritos,
               sum(qt_ing) filter (where {ALUNOS}) as qt_ing,
               sum(qt_mat) filter (where {ALUNOS}) as qt_mat,
               sum(qt_conc) filter (where {ALUNOS}) as qt_conc,
               sum(qt_sit_desvinculado) filter (where {ALUNOS}) as qt_desvinculado,
               sum(qt_sit_trancada) filter (where {ALUNOS}) as qt_trancada
        from silver_cursos group by 1, 2, 3""",
    # Função de janela: posição de cada UF no ano e média móvel de 3 anos da taxa
    "agg_uf_ano": f"""
        with a as (
            select ano, co_uf,
                   sum(qt_ing) as qt_ing, sum(qt_mat) as qt_mat, sum(qt_conc) as qt_conc,
                   sum(qt_mat) filter (where tp_modalidade_ensino = 1) as qt_mat_presencial,
                   sum(qt_mat) filter (where tp_modalidade_ensino = 2) as qt_mat_ead,
                   sum(qt_mat) filter (where tp_rede = 1) as qt_mat_publica
            from silver_cursos where {ALUNOS} and co_uf is not null group by 1, 2),
        t as (
            select a.ano, a.co_uf, p.sg_uf, p.no_regiao, p.populacao, p.origem as origem_populacao,
                   a.qt_ing, a.qt_mat, a.qt_conc, a.qt_mat_presencial, a.qt_mat_ead, a.qt_mat_publica,
                   1e5 * a.qt_mat / p.populacao as tx_mat_100mil,
                   1e5 * a.qt_ing / p.populacao as tx_ing_100mil,
                   1e5 * a.qt_mat_presencial / p.populacao as tx_mat_presencial_100mil,
                   1e5 * a.qt_mat_publica / p.populacao as tx_mat_publica_100mil,
                   a.qt_mat_ead / a.qt_mat as pct_mat_ead
            from a join populacao_uf p on p.co_uf = a.co_uf and p.ano = a.ano)
        select *,
               rank() over (partition by ano order by tx_mat_100mil desc) as rank_tx_mat,
               avg(tx_mat_100mil) over (partition by co_uf order by ano
                                        rows between 2 preceding and current row) as tx_mat_100mil_mm3
        from t""",
    "agg_perfil_ingressantes": f"""
        select ano, ds_rede, ds_modalidade_ensino,
               sum(qt_ing) as qt_ing, sum(qt_ing_fem) as qt_ing_fem, sum(qt_ing_ppi) as qt_ing_ppi,
               sum(qt_ing_branca) as qt_ing_branca, sum(qt_ing_cornd) as qt_ing_cor_nd,
               sum(qt_ing_25_mais) as qt_ing_25_mais, sum(qt_ing_18_24) as qt_ing_18_24,
               sum(qt_ing_noturno) as qt_ing_noturno, sum(qt_ing_fies) as qt_ing_fies,
               sum(coalesce(qt_ing_prounii, 0) + coalesce(qt_ing_prounip, 0)) as qt_ing_prouni,
               sum(qt_ing_reserva_vaga) as qt_ing_reserva_vaga,
               sum(qt_ing_procescpublica) as qt_ing_escola_publica,
               sum(qt_ing_procescprivada) as qt_ing_escola_privada,
               sum(qt_mat) as qt_mat, sum(qt_mat_fies) as qt_mat_fies,
               sum(coalesce(qt_mat_prounii, 0) + coalesce(qt_mat_prounip, 0)) as qt_mat_prouni
        from silver_cursos where {ALUNOS} group by 1, 2, 3""",
    "agg_area_ano": f"""
        select ano, no_cine_area_geral, ds_modalidade_ensino,
               sum(qt_ing) as qt_ing, sum(qt_mat) as qt_mat, sum(qt_conc) as qt_conc
        from silver_cursos where {ALUNOS} group by 1, 2, 3""",
    "agg_enade_resumo": """
        select ano, coalesce(ds_rede, 'Não casou com o Censo') as ds_rede, ds_modalidade_enade,
               coalesce(no_cine_area_geral, 'Não casou com o Censo') as no_cine_area_geral,
               count(*) as n_inscritos,
               count(*) filter (where fl_nota_valida) as n_notas_validas,
               avg(nt_ger) filter (where fl_nota_valida) as nt_ger_media,
               stddev_samp(nt_ger) filter (where fl_nota_valida) as nt_ger_dp,
               percentile(nt_ger, array(0.1, 0.25, 0.5, 0.75, 0.9)) filter (where fl_nota_valida) as nt_ger_quantis
        from silver_enade group by 1, 2, 3, 4""",
    "agg_enade_curso": f"""
        with a as (
            select ano, co_curso, count(*) as n_inscritos,
                   count(*) filter (where fl_nota_valida) as n_notas_validas,
                   avg(case when tp_pres = 555 then 0.0 else 1.0 end) as tx_ausencia,
                   avg(nt_ger) filter (where fl_nota_valida) as nt_ger_media,
                   avg(nt_fg) filter (where fl_nota_valida) as nt_fg_media,
                   avg(nt_ce) filter (where fl_nota_valida) as nt_ce_media,
                   first(co_ies, true) as co_ies, first(co_grupo, true) as co_grupo,
                   first(ds_rede, true) as ds_rede, first(ds_modalidade_enade, true) as ds_modalidade_enade,
                   first(no_cine_area_geral, true) as no_cine_area_geral, first(co_uf_curso, true) as co_uf_curso,
                   first(no_regiao, true) as no_regiao
            from silver_enade group by 1, 2),
        m as (select ano, co_curso, sum(qt_mat) as qt_mat_censo, sum(qt_ing) as qt_ing_censo
              from silver_cursos where {ALUNOS} group by 1, 2)
        select a.*, p.pct_fem, p.idade_media, p.idade_mediana, m.qt_mat_censo, m.qt_ing_censo
        from a left join silver_perfil p on p.ano = a.ano and p.co_curso = a.co_curso
               left join m on m.ano = a.ano and m.co_curso = a.co_curso""",
    # Tabela do painel: pequena (ano × UF × modalidade × rede) e completa, para filtros no banco
    "agg_painel": f"""
        select c.ano, c.sg_uf, c.no_uf, c.no_regiao, c.ds_modalidade_ensino, c.ds_rede,
               sum(c.qt_ing) as qt_ing, sum(c.qt_mat) as qt_mat, sum(c.qt_conc) as qt_conc,
               sum(c.qt_sit_desvinculado) as qt_desvinculado, sum(c.qt_ing_fem) as qt_ing_fem,
               sum(c.qt_mat_fem) as qt_mat_fem, sum(c.qt_ing_ppi) as qt_ing_ppi,
               sum(c.qt_ing_25_mais) as qt_ing_25_mais, max(p.populacao) as populacao
        from silver_cursos c left join populacao_uf p on p.co_uf = c.co_uf and p.ano = c.ano
        where c.{ALUNOS} group by 1, 2, 3, 4, 5, 6""",
}


# ======================================================================= catálogo
TABELAS_GOLD = ["dim_tempo", "dim_local", "dim_curso", "dim_ies", "dim_indicador", "ref_populacao_uf",
                "fato_indicadores", "fato_enade", "fato_indicadores_recorte", "fato_enade_recorte",
                *AGREGADOS]


def registrar_catalogo(spark: SparkSession, banco: str = "dw") -> list[str]:
    """Registra as tabelas da Gold no catálogo (Hive Metastore no cluster) para consulta via SQL."""
    spark.sql(f"create database if not exists {banco}")
    feitas = []
    for t in TABELAS_GOLD:
        caminho = f"{K.GOLD}/{t}"
        if not K.existe(caminho):
            continue
        spark.sql(f"drop table if exists {banco}.{t}")
        spark.sql(f"create table {banco}.{t} using parquet location '{caminho}'")
        if t.startswith(("fato_indicadores", "fato_enade")):
            try:  # no Hive Metastore as partições (ano=…) precisam ser registradas
                spark.sql(f"msck repair table {banco}.{t}")
            except Exception:  # catálogo em memória: descobre as partições sozinho
                pass
        feitas.append(t)
    return feitas


# ======================================================================= main
def gravar(df: DataFrame, nome: str, particao: str | None = None) -> None:
    w = df.write.mode("overwrite").option("compression", "zstd")
    (w.partitionBy(particao) if particao else w).parquet(f"{K.GOLD}/{nome}")


def main() -> int:
    spark = K.sessao("gold")
    tempos: dict = {}
    cursos = spark.read.parquet(f"{K.SILVER}/censo_cursos")
    longo = spark.read.parquet(f"{K.SILVER}/censo_indicadores")
    enade = spark.read.parquet(f"{K.SILVER}/enade_desempenho")
    perfil = spark.read.parquet(f"{K.SILVER}/enade_perfil_curso")
    pop = spark.read.parquet(f"{K.SILVER}/populacao_uf")
    mun = spark.read.parquet(f"{K.SILVER}/municipios")

    print("[dimensões]")
    with K.cronometro("dimensões", tempos):
        anos = sorted({r[0] for r in cursos.select("ano").distinct().collect()}
                      | {r[0] for r in enade.select("ano").distinct().collect()})
        d_tempo = dim_tempo(spark, anos)
        d_local = dim_local(cursos, mun)
        d_curso = dim_versionada(cursos, ATRIB_CURSO, "sk_curso", "co_curso")
        d_ies = dim_versionada(cursos, ATRIB_IES, "sk_ies", "co_ies")
        d_ind = dim_indicador(spark)
        for nome, df in [("dim_tempo", d_tempo), ("dim_local", d_local), ("dim_curso", d_curso),
                         ("dim_ies", d_ies), ("dim_indicador", d_ind)]:
            gravar(df, nome)
        gravar(pop.select("ano", "co_uf", "sg_uf", "no_regiao", "populacao", "origem"), "ref_populacao_uf")
        d_tempo, d_local, d_curso, d_ies, d_ind = (spark.read.parquet(f"{K.GOLD}/{n}") for n in
                                                   ("dim_tempo", "dim_local", "dim_curso", "dim_ies", "dim_indicador"))

    print("[fatos]")
    with K.cronometro("fato_indicadores", tempos):
        oferta = mapear_oferta(cursos, d_tempo, d_local, d_curso, d_ies).cache()
        n_cursos, n_oferta = cursos.count(), oferta.count()
        if n_cursos != n_oferta:
            raise RuntimeError(f"{n_cursos - n_oferta} linhas da Silver sem chave nas dimensões")
        gravar(fato_indicadores(longo, oferta, d_ind).repartition("ano"), "fato_indicadores", "ano")
    with K.cronometro("fato_enade", tempos):
        gravar(fato_enade(enade, oferta, d_tempo, d_local), "fato_enade", "ano")

    print("[agregados]")
    cursos.createOrReplaceTempView("silver_cursos")
    enade.createOrReplaceTempView("silver_enade")
    perfil.createOrReplaceTempView("silver_perfil")
    pop.createOrReplaceTempView("populacao_uf")
    with K.cronometro("agregados", tempos):
        for nome, sql in AGREGADOS.items():
            gravar(spark.sql(sql).orderBy(*spark.sql(sql).columns[:3]), nome)

    print("[recorte da camada de serviço]")
    fato = spark.read.parquet(f"{K.GOLD}/fato_indicadores")
    n_fato = fato.count()
    limiar = max(1, min(10_000, round(10_000 * RECORTE_LINHAS_ALVO / max(n_fato, 1))))
    regra = f"pmod(xxhash64(co_curso), 10000) < {limiar}"
    cursos_dim = spark.read.parquet(f"{K.GOLD}/dim_curso").select("sk_curso", "co_curso")
    fr = fato.join(F.broadcast(cursos_dim) if cursos_dim.count() < 2_000_000 else cursos_dim, "sk_curso") \
             .filter(regra).drop("co_curso")
    gravar(fr.select(*fato.columns), "fato_indicadores_recorte", "ano")
    fe = spark.read.parquet(f"{K.GOLD}/fato_enade")
    gravar(fe.filter(regra), "fato_enade_recorte", "ano")
    n_fr = spark.read.parquet(f"{K.GOLD}/fato_indicadores_recorte").count()
    n_fe = spark.read.parquet(f"{K.GOLD}/fato_enade_recorte").count()
    recorte = {"regra": regra, "fracao_cursos": limiar / 10_000, "linhas_fato": n_fato, "linhas_fato_recorte": n_fr,
               "linhas_enade": fe.count(), "linhas_enade_recorte": n_fe, "alvo": RECORTE_LINHAS_ALVO}
    K.gravar_texto(json.dumps(recorte, indent=2), f"{K.GOLD}/_recorte.json")
    (K.REPORTS / "recorte_servico.json").write_text(json.dumps(recorte, indent=2), encoding="utf-8")
    print(f"  {recorte}")

    print("[catálogo]")
    feitas = registrar_catalogo(spark)
    print(f"  banco dw: {len(feitas)} tabelas registradas")
    linhas = {t: spark.read.parquet(f"{K.GOLD}/{t}").count() for t in feitas}
    tam = {t: K.tamanho(f"{K.GOLD}/{t}") for t in feitas}
    resumo = pd.DataFrame({"linhas": linhas, "bytes": tam})
    resumo.to_csv(K.REPORTS / "gold_tabelas.csv", index_label="tabela")
    print(resumo.to_string())
    print(f"tempos: {tempos}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
