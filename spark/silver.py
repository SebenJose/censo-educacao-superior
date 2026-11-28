"""Etapa 2 da Parte 2 – camada Silver com PySpark (Bronze no HDFS → Silver em Parquet particionado).

Reimplementa em PySpark **todas** as decisões do log de limpeza da Parte 1 (src/limpeza.py, DuckDB).
As listas de colunas, os dicionários de decodificação e os textos do log vêm do próprio limpeza.py,
então as duas versões não divergem. Cada decisão é registrada em reports/log_limpeza_spark.csv com
as linhas afetadas, e spark/validar.py compara esse log e os totais com a Parte 1.

Novidades da Parte 2
  * Leitura da Bronze (CSV latin-1 original) com schema explícito (StructType), sem inferência.
  * censo_indicadores: a tabela de cursos em formato longo (uma linha por oferta de curso × ano ×
    indicador), base da tabela fato e responsável pelo volume ≥ 50 milhões de linhas.
  * População do IBGE interpolada com funções de janela em Spark SQL; integração por broadcast join.

Saídas em <DATALAKE>/silver/:
  censo_cursos/ (ano=…)        cursos de graduação tratados (1 linha por curso × local de oferta × ano)
  censo_indicadores/ (ano=…)   formato longo: id_linha, indicador, quantidade
  enade_desempenho/ (ano=…)    ENADE, 1 linha por inscrito, com atributos do curso e do Censo
  enade_perfil_curso/ (ano=…)  ENADE, perfil agregado por curso (sexo, idade)
  populacao_uf/                IBGE, população por UF e ano (2009–2024)
  municipios/                  IBGE, tabela de municípios

Uso:  python -m spark.silver            (no contêiner jupyter, ou local com DATALAKE=file://…)
"""
from __future__ import annotations

import re
import sys
from functools import reduce
from pathlib import Path

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from spark import comum as K  # noqa: E402
from spark.comum import C  # noqa: E402
import limpeza as L1  # noqa: E402  (src/limpeza.py da Parte 1: mesmas colunas, rótulos e regras)

MANTER_ZEROS_NO_LONGO = False  # zeros não viram linha na tabela longa (fato esparsa); ver README

# ======================================================================= log de limpeza
LOG: list[dict] = []
ATUAL: dict[str, int] = {}


def registrar(etapa, problema, decisao, justificativa, linhas_afetadas, linhas_antes=None, linhas_depois=None,
              tabela=None):
    """Mesmo contrato do registrar() da Parte 1."""
    tabela = tabela or etapa
    if linhas_antes is None:
        linhas_antes = ATUAL.get(tabela)
    if linhas_depois is None:
        linhas_depois = linhas_antes
    if linhas_depois is not None:
        ATUAL[tabela] = int(linhas_depois)
    LOG.append(dict(etapa=etapa, tabela=tabela, problema=problema, decisao=decisao, justificativa=justificativa,
                    linhas_afetadas=int(linhas_afetadas or 0),
                    linhas_antes=None if linhas_antes is None else int(linhas_antes),
                    linhas_depois=None if linhas_depois is None else int(linhas_depois)))
    print(f"  [{etapa}] {problema[:70]}: {int(linhas_afetadas or 0):,} linhas")


def nulo(c: str):
    """'' e '.' (marcador INEP de 'não aplicável') viram nulo — mesmo critério da Parte 1."""
    return F.expr(f"nullif(nullif(trim(`{c}`), ''), '.')")


def tc(c: str, tipo: str):
    """try_cast(nulo(c) as tipo)."""
    return F.expr(f"try_cast(nullif(nullif(trim(`{c}`), ''), '.') as {tipo})")


# ======================================================================= leitura da Bronze
def listar_arquivos(spark: SparkSession, caminho: str, sufixos=(".csv", ".txt")) -> list[str]:
    """Lista arquivos (recursivo) via API do Hadoop — funciona igual para hdfs:// e file://."""
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(caminho)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(p):
        return []
    it = fs.listFiles(p, True)
    saida = []
    while it.hasNext():
        s = it.next().getPath().toString()
        nome = s.rsplit("/", 1)[-1]
        if not nome.startswith(("_", ".")) and nome.lower().endswith(sufixos):
            saida.append(s)
    return sorted(saida)


def cabecalho(spark: SparkSession, arquivo: str) -> list[str]:
    linha = spark.read.text(arquivo).first()[0]
    return [c.strip().strip('"').lstrip("﻿") for c in linha.rstrip("\r").split(";")]


def tipo_por_regra(coluna: str) -> T.DataType:
    """Tipo esperado de cada coluna do layout INEP, pelo prefixo (regra do dicionário de dados)."""
    if coluna in ("NU_ANO_CENSO", "NU_ANO"):
        return T.ShortType()
    if coluna.startswith("QT_") or coluna in ("CO_IES", "CO_CURSO", "CO_MUNICIPIO", "CO_MUNIC_CURSO"):
        return T.IntegerType()
    if coluna.startswith(("TP_", "IN_")) or coluna in ("CO_UF", "CO_REGIAO"):
        return T.ByteType() if not coluna.startswith("TP_PR") else T.ShortType()
    if coluna.startswith("NT_"):
        return T.StringType()  # nota com vírgula decimal: convertida na Silver
    return T.StringType()


def esquema_explicito(colunas: list[str], tipado: bool) -> T.StructType:
    return T.StructType([T.StructField(c, tipo_por_regra(c) if tipado else T.StringType(), True)
                         for c in colunas])


def opcoes_csv(encoding: str = K.ENCODING_ORIGEM) -> dict:
    return dict(sep=";", header=True, encoding=encoding, quote='"', escape='"', mode="PERMISSIVE")


def ler_bronze(spark: SparkSession, tabela: str, tipado: bool = False, inferir: bool = False) -> DataFrame:
    """Lê todos os anos de uma tabela da Bronze.

    O layout muda entre anos (colunas entram e saem), e o leitor CSV do Spark aplica o schema por
    posição. Por isso cada arquivo é lido com o schema explícito montado a partir do seu próprio
    cabeçalho, e os anos são unidos por nome (unionByName). Por padrão todas as colunas são lidas
    como texto (cópia fiel; a tipagem com contagem de falhas é feita na Silver, como na Parte 1).
    `inferir=True` usa inferSchema do Spark, só para a comparação de tempo.
    """
    partes = []
    for arq in listar_arquivos(spark, f"{K.BRONZE}/{tabela}"):
        m = re.search(r"ano=(\d{4})", arq)
        leitor = spark.read.options(**opcoes_csv())
        if inferir:
            df = leitor.option("inferSchema", True).csv(arq)
        else:
            df = leitor.schema(esquema_explicito(cabecalho(spark, arq), tipado)).csv(arq)
        partes.append(df.withColumn("_ano_particao", F.lit(int(m.group(1)) if m else None).cast("smallint"))
                        .withColumn("_arquivo_origem", F.input_file_name()))
    if not partes:
        raise FileNotFoundError(f"nada em {K.BRONZE}/{tabela} — rode antes: python -m hdfs.ingestao")
    return reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), partes)


# ======================================================================= CENSO
def limpar_censo(spark: SparkSession) -> DataFrame:
    print("\n[Censo – cursos]")
    bronze = ler_bronze(spark, "censo_cursos")
    disponiveis = set(bronze.columns) - {"_ano_particao", "_arquivo_origem"}

    # ---- contagens sobre a Bronze em uma única passada
    checar = [c for c in L1.COLS_QT + ["CO_CURSO", "CO_IES", "CO_MUNICIPIO"] if c in disponiveis]
    aggs = [F.count(F.lit(1)).alias("n0")]
    aggs += [F.sum(F.when(nulo(c).isNotNull() & tc(c, "int").isNull(), 1).otherwise(0)).alias(f"falha_{c}")
             for c in checar]
    aggs.append(F.sum(F.when(F.col("CO_CINE_ROTULO").contains('"'), 1).otherwise(0)).alias("n_aspas")
                if "CO_CINE_ROTULO" in disponiveis else F.lit(0).alias("n_aspas"))
    aggs.append(F.sum(F.when((F.trim("QT_MAT") == ".") | (F.trim("QT_ING") == "."), 1).otherwise(0)).alias("n_ponto"))
    r = bronze.agg(*aggs).first().asDict()
    n0 = r["n0"]

    # ---- 1. nomes e tipos
    sel = []
    for c in L1.COLS_ID + L1.COLS_QT:
        alvo = L1.snake(c)
        if c not in disponiveis:
            sel.append(F.lit(None).cast("int").alias(alvo))
        elif c.startswith("QT_"):
            sel.append(tc(c, "int").alias(alvo))
        elif c in L1.INTEIROS_PEQ:
            sel.append(tc(c, "tinyint").alias(alvo))
        elif c == "NU_ANO_CENSO":
            sel.append(F.col(c).cast("smallint").alias("ano"))
        elif c in ("CO_MUNICIPIO", "CO_IES", "CO_CURSO"):
            sel.append(tc(c, "int").alias(alvo))
        elif c == "CO_CINE_ROTULO":
            sel.append(F.expr(f"nullif(replace(nullif(nullif(trim(`{c}`), ''), '.'), '\"', ''), '')").alias(alvo))
        else:
            sel.append(nulo(c).alias(alvo))
    t = bronze.select(*sel)
    registrar("censo", "Nomes de colunas em MAIÚSCULAS com prefixos INEP", "Padronizados para snake_case "
              f"sem acento; {len(disponiveis)}→{len(L1.COLS_ID + L1.COLS_QT)} colunas mantidas (demais seguem no bronze)",
              "Legibilidade e consistência entre anos; colunas não usadas nas perguntas reduzem memória",
              n0, n0, n0)
    total_falhas = sum(r[f"falha_{c}"] or 0 for c in checar)
    registrar("censo", "Tipos: tudo VARCHAR no bronze", "Cast para TINYINT/SMALLINT/INTEGER com try_cast",
              f"Inteiros de tamanho adequado reduzem memória; valores não numéricos viram nulo "
              f"(falhas de conversão: {total_falhas})", total_falhas)
    registrar("censo", "CO_CINE_ROTULO com aspas duplicadas (ex.: \"\"\"0011A09\"\"\")",
              "Removidas as aspas", "Padroniza o código CINE para junções e decodificação", r["n_aspas"])
    registrar("censo", "Marcador '.' (não aplicável) em campos numéricos", "Convertido para NULL",
              "No layout INEP '.' significa 'não se aplica', não zero", r["n_ponto"])

    # ---- 2. nível acadêmico: só graduação (eqNullSafe preserva os nulos, como o DELETE da Parte 1)
    n_seq = t.filter(F.col("tp_nivel_academico") == 2).count()
    t = t.filter(~F.col("tp_nivel_academico").eqNullSafe(2))
    registrar("censo", "Cursos sequenciais de formação específica (TP_NIVEL_ACADEMICO=2)", "Removidos",
              "O escopo é graduação; sequenciais não entram nas estatísticas oficiais de graduação do INEP",
              n_seq, n0, n0 - n_seq)
    n1 = n0 - n_seq

    # ---- 3. duplicados
    t = t.distinct().cache()
    n_dist = t.count()
    n_dup_exato = n1 - n_dist
    registrar("censo", "Linhas duplicadas exatas", "Removidas", "Repetição pura não carrega informação",
              n_dup_exato, n1, n_dist)
    chave = ["ano", "co_curso", "co_municipio", "tp_dimensao"]
    w = Window.partitionBy(*chave)            # função de janela: tamanho do grupo da chave
    t = t.withColumn("fl_chave_duplicada", F.count(F.lit(1)).over(w) > 1)
    n_dup_chave = (t.groupBy(*chave).count().filter("count > 1")
                    .agg(F.coalesce(F.sum(F.col("count") - 1), F.lit(0))).first()[0])
    registrar("censo", "Chave (ano, curso, município, dimensão) repetida com conteúdo diferente",
              "Mantidas e marcadas (fl_chave_duplicada)",
              "Sem critério objetivo para escolher a linha correta; somar ambas preserva os totais INEP",
              n_dup_chave)

    # ---- 4. dimensão geográfica
    dims = {r_["tp_dimensao"]: r_["count"] for r_ in t.groupBy("tp_dimensao").count().collect()}
    registrar("censo", "TP_DIMENSAO=3: EAD 'somente nível Brasil' repete o curso EAD sem alunos por município",
              "Mantidas e marcadas (fl_conta_alunos=false); excluídas de somas de ingressantes/matrículas",
              "Somar dimensões 2 e 3 contaria o mesmo curso EAD duas vezes; vagas/inscritos EAD só existem na dim. 3",
              dims.get(3, 0))
    registrar("censo", "TP_DIMENSAO=4: EAD ofertado no exterior (sem UF)",
              "Mantidas; UF = 'Exterior' em análises regionais", "São alunos de IES brasileiras; entram no total Brasil",
              dims.get(4, 0))

    # ---- 5. harmonização: categoria administrativa de 2009 herdada da IES em 2010
    cat = F.col("tp_categoria_administrativa")
    n_cat = t.filter(cat.isin(6, 8, 9)).count()
    cat2010 = (t.filter((F.col("ano") == 2010) & cat.isin(1, 2, 3, 4, 5, 7))
                .groupBy("co_ies").agg(F.min(cat).alias("cat10")))   # min = escolha determinística
    t = t.join(F.broadcast(cat2010), "co_ies", "left")
    n_cat_ies = t.filter(cat.isin(6, 8, 9) & F.col("cat10").isNotNull()).count()
    fallback = F.when(cat == 6, 4).when(cat.isin(8, 9), 5)
    t = t.withColumn("tp_categoria_administrativa",
                     F.when(cat.isin(6, 8, 9), F.coalesce("cat10", fallback)).otherwise(cat).cast("tinyint")
                     ).drop("cat10")
    registrar("censo", "Categorias administrativas 6/8/9 (particular/comunitária/confessional) existem só em 2009",
              f"Herdada a categoria declarada pela mesma IES em 2010 ({n_cat_ies:,} linhas); sem IES em 2010: "
              "6→4 (com fins lucrativos), 8/9→5 (sem fins lucrativos)",
              "Mapear 6→4 em bloco criava queda artificial de 3,4 mi → 2,1 mi matrículas 'com fins lucrativos' "
              "entre 2009 e 2010: 46% das matrículas 'particulares' eram de IES sem fins lucrativos", n_cat)
    n_rede = t.filter(F.col("tp_rede").isNull()).count()
    t = t.withColumn("tp_rede", F.coalesce(
        "tp_rede", F.when(cat.isin(1, 2, 3, 7), 1).when(cat.isin(4, 5), 2)).cast("tinyint"))
    registrar("censo", "TP_REDE ausente (praticamente todo o ano de 2013)",
              "Derivada da categoria administrativa (1, 2, 3, 7 → Pública; 4, 5 → Privada)",
              "Nos demais anos a relação categoria→rede é determinística (0 exceções); sem isso a série "
              "pública × privada some em 2013", n_rede)

    # ---- 6. UF/região a partir do código IBGE (tabela pequena → broadcast join)
    n_sem_uf = t.filter(F.col("co_uf").isNull() & F.col("tp_dimensao").isin(1, 2)).count()
    registrar("censo", "UF ausente em cursos presenciais/EAD por município",
              "Mantidas como 'Não informado'", "Não há como inferir a UF sem o município", n_sem_uf)
    ufs = spark.createDataFrame([(k, v[0], v[1], v[2]) for k, v in C.UFS.items()],
                                "co_uf tinyint, sg_uf_ibge string, no_uf string, no_regiao string")
    t = t.join(F.broadcast(ufs), "co_uf", "left")
    n_uf_div = t.filter(F.col("sg_uf") != F.col("sg_uf_ibge")).count()
    d4 = F.col("tp_dimensao") == 4
    t = (t.withColumn("sg_uf", F.coalesce("sg_uf_ibge", F.when(d4, "EX").otherwise("NI")))
          .withColumn("no_uf", F.coalesce("no_uf", F.when(d4, "Exterior").otherwise("Não informado")))
          .withColumn("no_regiao", F.coalesce("no_regiao", F.when(d4, "Exterior").otherwise("Não informado")))
          .drop("sg_uf_ibge", "co_regiao"))
    registrar("censo", "Sigla de UF divergente do código IBGE", "Sigla/região recalculadas a partir de CO_UF",
              "O código IBGE é a chave canônica", n_uf_div)

    # ---- 7. fora do domínio / inconsistências
    qts = [L1.snake(c) for c in L1.COLS_QT]
    soma_faixas = reduce(lambda a, b: a + b, [F.coalesce(F.col(f"qt_mat_{f.lower()}"), F.lit(0)) for f in L1.FAIXAS])
    t = (t.withColumn("fl_incons_sexo_ing", F.col("qt_ing").isNotNull()
                      & ((F.col("qt_ing_fem") + F.col("qt_ing_masc")) != F.col("qt_ing")))
          .withColumn("fl_incons_idade_mat", F.col("qt_mat").isNotNull() & (soma_faixas != F.col("qt_mat"))))
    r = t.agg(
        F.sum(F.when(reduce(lambda a, b: a | b, [F.col(c) < 0 for c in qts]), 1).otherwise(0)).alias("neg"),
        F.sum(F.when(F.col("fl_incons_sexo_ing"), 1).otherwise(0)).alias("sexo"),
        F.sum(F.when(F.col("fl_incons_idade_mat"), 1).otherwise(0)).alias("idade"),
        F.sum(F.when((F.col("qt_conc") > F.col("qt_mat") + F.col("qt_conc")) & F.col("qt_mat").isNotNull(), 1)
              .otherwise(0)).alias("conc"),
    ).first()
    registrar("censo", "Contagens negativas", "Seriam convertidas para NULL", "Contagem não pode ser negativa", r["neg"])
    registrar("censo", "Soma feminino+masculino ≠ total de ingressantes",
              "Marcadas (fl_incons_sexo_ing); totais preservados",
              "Inconsistência rara de declaração; o total é o dado oficial", r["sexo"])
    registrar("censo", "Soma das faixas etárias ≠ total de matrículas", "Marcadas (fl_incons_idade_mat)",
              "Idem; afeta apenas análises por faixa etária", r["idade"])
    registrar("censo", "Concluintes acima do estoque de matrículas", "Nenhuma ação (verificação)",
              "Checagem de plausibilidade", r["conc"])

    # ---- 8. ausentes
    r = t.agg(
        F.sum(F.when(F.col("co_cine_area_geral").isNull(), 1).otherwise(0)).alias("area"),
        F.sum(F.when(F.col("qt_mat").isNull() & F.col("tp_dimensao").isin(1, 2, 4), 1).otherwise(0)).alias("qtnull"),
        F.sum(F.when(F.col("ano") == 2009, 1).otherwise(0)).alias("esc"),
        F.sum(F.when(F.col("in_gratuito").isNull(), 1).otherwise(0)).alias("grat"),
    ).first()
    sem_area = F.col("co_cine_area_geral").isNull()
    t = (t.withColumn("no_cine_area_geral", F.when(sem_area, "Área não informada").otherwise(F.col("no_cine_area_geral")))
          .withColumn("co_cine_area_geral", F.when(sem_area, "99").otherwise(F.col("co_cine_area_geral"))))
    registrar("censo", "Área CINE ausente", "Categoria própria 'Área não informada' (99)",
              "Remover enviesaria a série; imputar área a partir do nome do curso seria arbitrário", r["area"])
    registrar("censo", "QT_MAT nulo em linhas que deveriam ter alunos", "Mantido NULL (não imputado)",
              "Imputar 0 confundiria 'não informado' com 'sem alunos'; somas ignoram nulos", r["qtnull"])
    for c in ("qt_ing_procescpublica", "qt_ing_procescprivada"):
        t = t.withColumn(c, F.when(F.col("ano") == 2009, F.lit(None).cast("int")).otherwise(F.col(c)))
    registrar("censo", "Escola de origem do ingressante (QT_ING_PROCESC*) zerada em 2009 e parcial em 2010–2012",
              "2009 → NULL; % escola pública calculado sobre ingressantes com origem informada; "
              "série confiável a partir de 2013",
              "Em 2009 o campo não foi coletado (todo zero); até 2012 pública+privada < ingressantes. "
              "Usar o total de ingressantes como denominador criaria um 'salto' de 0% para 71% que é artefato",
              r["esc"])
    registrar("censo", "IN_GRATUITO ausente (não coletado em 2009)", "Mantido NULL",
              "Variável inexistente no ano; ver dicionário INEP", r["grat"])

    # ---- 9. outliers: IQR em log1p das matrículas, por modalidade (percentil exato, como quantile_cont)
    lq = F.log(1 + F.col("qt_mat"))
    s = (t.filter((F.col("qt_mat") > 0) & F.col("tp_dimensao").isin(1, 2))
          .groupBy(F.col("tp_modalidade_ensino").alias("_m"))
          .agg(F.expr("percentile(ln(1 + qt_mat), 0.25)").alias("_q1"),
               F.expr("percentile(ln(1 + qt_mat), 0.75)").alias("_q3")))
    t = (t.join(F.broadcast(s), t.tp_modalidade_ensino == s._m, "left")
          .withColumn("fl_outlier_mat", F.coalesce(
              (F.col("qt_mat") > 0) & (lq > F.col("_q3") + 1.5 * (F.col("_q3") - F.col("_q1"))), F.lit(False)))
          .drop("_m", "_q1", "_q3"))
    n_out = t.filter("fl_outlier_mat").count()
    registrar("censo", "Cursos com matrículas extremas (IQR em log1p, por modalidade)",
              "Mantidos e marcados (fl_outlier_mat)",
              "São fenômeno real (grandes cursos EAD/Direito/Pedagogia), não erro de digitação", n_out)

    # ---- 10. decodificação + variáveis derivadas
    for col, mapa in L1.ROTULOS.items():
        expr = F.lit("Não informado")
        for k, v in reversed(list(mapa.items())):
            expr = F.when(F.col(col) == k, v).otherwise(expr)
        t = t.withColumn(col.replace("tp_", "ds_"), expr)
    soma = lambda cols: reduce(lambda a, b: a + b, [F.coalesce(F.col(c), F.lit(0)) for c in cols])  # noqa: E731
    t = (t.withColumn("fl_conta_alunos", F.col("tp_dimensao").isin(1, 2, 4))
          .withColumn("quadrienio", F.when(F.col("ano") <= 2012, "2009–2012").when(F.col("ano") <= 2016, "2013–2016")
                      .when(F.col("ano") <= 2020, "2017–2020").otherwise("2021–2024"))
          .withColumn("qt_ing_ppi", soma(["qt_ing_preta", "qt_ing_parda", "qt_ing_indigena"]))
          .withColumn("qt_mat_ppi", soma(["qt_mat_preta", "qt_mat_parda", "qt_mat_indigena"]))
          .withColumn("qt_ing_25_mais", soma(["qt_ing_25_29", "qt_ing_30_34", "qt_ing_35_39", "qt_ing_40_49",
                                              "qt_ing_50_59", "qt_ing_60_mais"])))
    t = t.cache()
    n_t = t.count()
    registrar("censo", "Códigos numéricos sem rótulo (rede, categoria, organização, grau, modalidade, dimensão)",
              "Decodificados via dicionário INEP em colunas ds_*", "Leitura direta nos gráficos/tabelas", n_t)
    return t


# ======================================================================= IBGE
SIDRA_SCHEMA = T.ArrayType(T.MapType(T.StringType(), T.StringType()))


def ler_sidra(spark: SparkSession, nome: str) -> DataFrame:
    """Lê a resposta JSON original da API SIDRA (lista de objetos; o 1º é o cabeçalho)."""
    texto = spark.read.text(f"{K.BRONZE}/ibge/{nome}.json", wholetext=True)
    linhas = texto.select(F.explode(F.from_json("value", SIDRA_SCHEMA)).alias("r"))
    rotulos = linhas.first()["r"]
    chave_ano = next((k for k, v in rotulos.items() if k.endswith("C") and str(v).startswith("Ano")), "D3C")
    chave_uf = next((k for k, v in rotulos.items() if k.endswith("C") and "Unidade da Federação" in str(v)), "D1C")
    return (linhas.filter(F.col("r")["V"] != "Valor")
            .select(F.col("r")[chave_uf].cast("int").alias("co_uf"),
                    F.col("r")[chave_ano].cast("int").alias("ano"),
                    F.expr("try_cast(r['V'] as double)").alias("populacao"))
            .withColumn("origem", F.lit(nome)).dropna(subset=["populacao"]))


MUN_SCHEMA = T.ArrayType(T.StructType([
    T.StructField("id", T.LongType()), T.StructField("nome", T.StringType()),
    T.StructField("microrregiao", T.StructType([T.StructField("mesorregiao", T.StructType([
        T.StructField("UF", T.StructType([T.StructField("id", T.IntegerType()), T.StructField("sigla", T.StringType()),
                                          T.StructField("regiao", T.StructType([T.StructField("nome", T.StringType())]))]))]))])),
    T.StructField("regiao-imediata", T.StructType([T.StructField("regiao-intermediaria", T.StructType([
        T.StructField("UF", T.StructType([T.StructField("id", T.IntegerType()), T.StructField("sigla", T.StringType()),
                                          T.StructField("regiao", T.StructType([T.StructField("nome", T.StringType())]))]))]))])),
]))


def limpar_ibge(spark: SparkSession, cursos: DataFrame) -> tuple[DataFrame, DataFrame]:
    print("\n[IBGE – população e municípios]")
    bruto = reduce(DataFrame.unionByName, [ler_sidra(spark, n) for n in
                   ("sidra_6579_estimativas", "sidra_4709_censo2022", "sidra_1378_censo2010")])
    bruto = bruto.filter(F.col("co_uf").isin(list(C.UFS)))
    bruto.createOrReplaceTempView("pop_bruta")
    spark.createDataFrame([(u, a) for u in C.UFS for a in range(2001, 2027)],
                          "co_uf int, ano int").createOrReplaceTempView("grade_pop")
    anos = ",".join(map(str, C.ANOS_CENSO))
    faltantes = spark.sql(f"""
        select count(*) from grade_pop g left anti join pop_bruta p using (co_uf, ano)
        where g.ano in ({anos})""").first()[0]
    # Transformação em Spark SQL com funções de janela: prioriza o Censo sobre a estimativa e
    # interpola linearmente os anos sem dado entre o último e o próximo ano conhecidos.
    pop = spark.sql(f"""
        with priorizada as (
            select co_uf, ano, populacao, origem from (
                select *, row_number() over (partition by co_uf, ano
                          order by case when origem like '%censo%' then 0 else 1 end) as rn
                from pop_bruta) where rn = 1),
        grade as (
            select g.co_uf, g.ano, p.populacao, p.origem,
                   case when p.populacao is not null then g.ano end as ano_conhecido
            from grade_pop g left join priorizada p using (co_uf, ano)),
        vizinhos as (
            select *,
                   last(populacao, true)  over (partition by co_uf order by ano rows between unbounded preceding and current row) as p_ant,
                   last(ano_conhecido, true) over (partition by co_uf order by ano rows between unbounded preceding and current row) as a_ant,
                   first(populacao, true) over (partition by co_uf order by ano rows between current row and unbounded following) as p_prox,
                   first(ano_conhecido, true) over (partition by co_uf order by ano rows between current row and unbounded following) as a_prox
            from grade)
        select co_uf, ano,
               cast(bround(coalesce(populacao,
                    case when a_ant is not null and a_prox is not null
                         then p_ant + (p_prox - p_ant) * (ano - a_ant) / (a_prox - a_ant) end), 0) as bigint) as populacao,
               coalesce(origem, 'interpolação linear') as origem
        from vizinhos where ano in ({anos})""")
    ufs = spark.createDataFrame([(k, v[0], v[2]) for k, v in C.UFS.items()], "co_uf int, sg_uf string, no_regiao string")
    pop = pop.join(F.broadcast(ufs), "co_uf").orderBy("co_uf", "ano").cache()
    n_pop = pop.count()
    anos_falt = [r_[0] for r_ in spark.sql(f"""select distinct g.ano from grade_pop g left anti join pop_bruta p
                 using (co_uf, ano) where g.ano in ({anos}) order by 1""").collect()]
    registrar("ibge", f"População ausente nos anos {anos_falt} (sem estimativa publicada)",
              "Interpolação linear entre anos vizinhos, por UF",
              "Crescimento populacional é suave; erro esperado < 1%", faltantes, n_pop, n_pop, tabela="populacao_uf")

    # municípios (API de Localidades)
    texto = spark.read.text(f"{K.BRONZE}/ibge/municipios.json", wholetext=True)
    m = texto.select(F.explode(F.from_json("value", MUN_SCHEMA)).alias("m")).select("m.*")
    uf1, uf2 = F.col("microrregiao.mesorregiao.UF"), F.col("`regiao-imediata`.`regiao-intermediaria`.UF")
    mun = m.select(F.col("id").alias("co_municipio"), F.col("nome").alias("no_municipio"),
                   F.coalesce(uf1.id, uf2.id).alias("co_uf"), F.coalesce(uf1.sigla, uf2.sigla).alias("sg_uf"),
                   F.coalesce(uf1.regiao.nome, uf2.regiao.nome).alias("no_regiao")).cache()

    # integridade município INEP × IBGE (anti join)
    com_mun = cursos.filter(F.col("co_municipio").isNotNull())
    n_mun = com_mun.count()
    n_mun_nao = com_mun.join(F.broadcast(mun.select("co_municipio")), "co_municipio", "left_anti").count()
    registrar("censo", "Código de município do INEP sem correspondência na tabela IBGE",
              "Verificação de integridade (left join); sem remoção",
              f"{n_mun - n_mun_nao:,} de {n_mun:,} linhas com município casaram "
              f"({100 * (n_mun - n_mun_nao) / max(n_mun, 1):.3f}%)", n_mun_nao)

    # integração Censo × população (chave UF × ano); a população é minúscula → broadcast join
    alunos = cursos.filter("fl_conta_alunos")
    n = alunos.count()
    nao = alunos.join(F.broadcast(pop.select("co_uf", "ano")), ["co_uf", "ano"], "left_anti").count()
    registrar("integracao", "Linhas do Censo sem população (chave UF×ano)",
              "Ficam fora das taxas por 100 mil hab., mas dentro do total Brasil",
              f"{n - nao:,} de {n:,} linhas com alunos casaram ({100 * (n - nao) / max(n, 1):.2f}%); "
              "as que não casam são EAD no exterior/sem UF", nao, tabela="censo")
    return pop, mun


# ======================================================================= ENADE
def limpar_enade(spark: SparkSession, cursos: DataFrame) -> tuple[DataFrame, DataFrame]:
    print("\n[ENADE]")
    nota = lambda c: F.expr(f"try_cast(replace(nullif(nullif(trim(`{c}`), ''), '.'), ',', '.') as double)")  # noqa: E731
    b = ler_bronze(spark, "enade_desempenho")
    e = b.select(F.col("NU_ANO").cast("smallint").alias("ano"), F.expr("try_cast(CO_CURSO as int)").alias("co_curso"),
                 F.expr("try_cast(TP_PRES as smallint)").alias("tp_pres"), tc("TP_PR_GER", "smallint").alias("tp_pr_ger"),
                 nota("NT_GER").alias("nt_ger"), nota("NT_FG").alias("nt_fg"), nota("NT_CE").alias("nt_ce"))
    n0 = e.count()
    registrar("enade", "Notas com vírgula decimal/strings e '.' como ausente",
              "Normalizado separador e convertido para DOUBLE", "Tipagem numérica para estatísticas", n0, n0, n0)
    fora = lambda c: (F.col(c) < 0) | (F.col(c) > 100)  # noqa: E731
    n_fora = e.filter(fora("nt_ger") | fora("nt_fg") | fora("nt_ce")).count()
    e = e.withColumn("nt_ger", F.when(fora("nt_ger"), F.lit(None).cast("double")).otherwise(F.col("nt_ger")))
    registrar("enade", "Notas fora do domínio 0–100", "Convertidas para NULL", "Domínio definido no dicionário", n_fora)

    pres = F.lit("Outro")
    for k, v in reversed(list(L1.PRESENCA.items())):
        pres = F.when(F.col("tp_pres") == k, v).otherwise(pres)
    e = (e.withColumn("ds_presenca", pres)
          .withColumn("fl_nota_valida", (F.col("tp_pres") == 555) & (F.col("tp_pr_ger") == 555)
                      & F.col("nt_ger").isNotNull())).cache()
    registrar("enade", "Inscritos ausentes, eliminados ou com prova em branco/desconsiderada",
              "Mantidos e marcados (fl_nota_valida=false); fora das médias de nota",
              "Remover apagaria a informação de abstenção, que também é resultado",
              e.filter(~F.col("fl_nota_valida")).count())
    registrar("enade", "Presentes sem nota geral", "Fora das médias (fl_nota_valida=false)",
              "Sem nota não há o que imputar com segurança",
              e.filter((F.col("tp_pres") == 555) & F.col("nt_ger").isNull()).count())

    # atributos de curso (arq1): 1 linha por curso-ano
    ec = ler_bronze(spark, "enade_curso").select(
        F.col("NU_ANO").cast("smallint").alias("ano"), F.expr("try_cast(CO_CURSO as int)").alias("co_curso"),
        F.expr("try_cast(CO_IES as int)").alias("co_ies"), F.expr("try_cast(CO_GRUPO as int)").alias("co_grupo"),
        F.expr("try_cast(CO_MODALIDADE as tinyint)").alias("co_modalidade_enade"),
        F.expr("try_cast(CO_MUNIC_CURSO as int)").alias("co_munic_curso"),
        F.expr("try_cast(CO_UF_CURSO as tinyint)").alias("co_uf_curso"),
        F.expr("try_cast(CO_REGIAO_CURSO as tinyint)").alias("co_regiao_curso")).distinct().cache()
    n_conf = ec.groupBy("ano", "co_curso").count().filter("count > 1").count()
    n_ec0 = ec.count()
    w = Window.partitionBy("ano", "co_curso").orderBy(F.col("co_munic_curso").asc_nulls_last())
    ec = ec.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn").cache()
    registrar("enade", "Atributos de curso repetidos 1×estudante no arquivo arq1",
              "Deduplicados para 1 linha por (ano, curso)",
              f"Cursos com atributos conflitantes: {n_conf} (mantida a 1ª ocorrência)", n_conf,
              n_ec0, ec.count(), tabela="enade_curso")

    cc = cursos.groupBy("ano", "co_curso").agg(*[F.first(c, ignorenulls=True).alias(c) for c in (
        "ds_rede", "ds_categoria_administrativa", "ds_modalidade_ensino", "ds_grau_academico",
        "no_cine_area_geral", "no_cine_rotulo", "ds_organizacao_academica")])
    regiao = F.lit(None).cast("string")
    for k, v in reversed(list(L1.REGIAO.items())):
        regiao = F.when(F.col("co_regiao_curso") == k, v).otherwise(regiao)
    silver = (e.join(ec, ["ano", "co_curso"], "left").join(cc, ["ano", "co_curso"], "left")
               .withColumn("no_regiao", regiao)
               .withColumn("ds_modalidade_enade", F.when(F.col("co_modalidade_enade") == 0, "EAD")
                           .when(F.col("co_modalidade_enade") == 1, "Presencial"))).cache()
    nao_ec = silver.filter(F.col("co_ies").isNull()).count()
    nao_cc = silver.filter(F.col("ds_rede").isNull()).count()
    registrar("integracao", "Inscritos ENADE sem curso no arquivo de cursos do ENADE (arq1)",
              "Mantidos; atributos de curso nulos", f"{n0 - nao_ec:,} de {n0:,} casaram", nao_ec, tabela="enade")
    registrar("integracao", "Inscritos ENADE cujo CO_CURSO não aparece no Censo do mesmo ano",
              "Mantidos; rede/área CINE ficam nulas",
              f"{n0 - nao_cc:,} de {n0:,} casaram ({100 * (n0 - nao_cc) / max(n0, 1):.2f}%); cursos extintos/não recenseados",
              nao_cc, tabela="enade")

    # perfil por curso (sexo e idade: arquivos LGPD, não ligáveis ao estudante)
    sx = ler_bronze(spark, "enade_sexo").select(
        F.col("NU_ANO").cast("smallint").alias("ano"), F.expr("try_cast(CO_CURSO as int)").alias("co_curso"),
        F.upper(F.trim("TP_SEXO")).alias("sexo")).cache()
    idd = ler_bronze(spark, "enade_idade").select(
        F.col("NU_ANO").cast("smallint").alias("ano"), F.expr("try_cast(CO_CURSO as int)").alias("co_curso"),
        tc("NU_IDADE", "smallint").alias("idade")).cache()
    n_sx = sx.count()
    n_id = idd.count()
    registrar("enade", "Sexo fora de {M,F} (ex.: código 9/N)", "Categoria 'Não informado'; fora do % feminino",
              "Remover reduziria o denominador de forma arbitrária",
              sx.filter(~F.col("sexo").isin("M", "F")).count(), n_sx, n_sx, tabela="enade_sexo")
    registrar("enade", "Idade ausente ou implausível (<16 ou >90)", "Convertida para NULL",
              "Erro de cadastro; não entra na média",
              idd.filter(F.col("idade").isNull() | (F.col("idade") < 16) | (F.col("idade") > 90)).count(),
              n_id, n_id, tabela="enade_idade")
    a = sx.groupBy("ano", "co_curso").agg(
        F.count(F.lit(1)).alias("n_inscritos_sexo"),
        F.avg(F.when(F.col("sexo") == "F", 1.0).when(F.col("sexo") == "M", 0.0)).alias("pct_fem"))
    ok = F.when(F.col("idade").between(16, 90), F.col("idade"))
    bb = idd.groupBy("ano", "co_curso").agg(F.avg(ok).alias("idade_media"),
                                            F.expr("percentile(case when idade between 16 and 90 then idade end, 0.5)")
                                            .alias("idade_mediana"))
    perfil = a.join(bb, ["ano", "co_curso"], "full")
    return silver, perfil


# ======================================================================= formato longo
INDICADORES_ALUNOS = [L1.snake(c) for c in L1.COLS_QT if c not in ("QT_CURSO", "QT_VG_TOTAL", "QT_INSCRITO_TOTAL")]
INDICADORES_OFERTA = ["qt_vg_total", "qt_inscrito_total"]


def formato_longo(cursos: DataFrame, manter_zeros: bool = MANTER_ZEROS_NO_LONGO) -> DataFrame:
    """Despivota os indicadores QT_* (uma linha por oferta × ano × indicador).

    Mesmas regras de soma da Parte 1: indicadores de alunos só nas linhas que contam alunos
    (dimensões 1, 2 e 4); vagas e inscritos só nas dimensões 1 (presencial) e 3 (EAD nível Brasil).
    """
    def stack(df, cols):
        pares = ", ".join(f"'{c}', `{c}`" for c in cols)
        return df.select("id_linha", "ano", F.expr(f"stack({len(cols)}, {pares}) as (indicador, quantidade)"))

    alunos = stack(cursos.filter("fl_conta_alunos"), INDICADORES_ALUNOS)
    oferta = stack(cursos.filter(F.col("tp_dimensao").isin(1, 3)), INDICADORES_OFERTA)
    longo = alunos.unionByName(oferta).filter(F.col("quantidade").isNotNull())
    if not manter_zeros:
        longo = longo.filter(F.col("quantidade") != 0)
    return longo


# ======================================================================= main
def gravar(df: DataFrame, nome: str, particao: str | None = "ano") -> str:
    destino = f"{K.SILVER}/{nome}"
    w = df.write.mode("overwrite").option("compression", "zstd")
    (w.partitionBy(particao) if particao else w).parquet(destino)
    return destino


def main() -> int:
    spark = K.sessao("silver")
    print(f"Bronze: {K.BRONZE}\nSilver: {K.SILVER}")
    tempos: dict = {}
    with K.cronometro("censo", tempos):
        cursos = limpar_censo(spark)
    with K.cronometro("ibge", tempos):
        pop, mun = limpar_ibge(spark, cursos)
    with K.cronometro("enade", tempos):
        enade, perfil = limpar_enade(spark, cursos)

    print("\n[gravando silver]")
    # id_linha identifica cada linha tratada e liga a tabela longa à larga
    cursos = cursos.withColumn("id_linha", F.monotonically_increasing_id())
    with K.cronometro("gravar censo_cursos", tempos):
        gravar(cursos.orderBy("ano", "co_curso"), "censo_cursos")
    cursos = spark.read.parquet(f"{K.SILVER}/censo_cursos")
    with K.cronometro("gravar censo_indicadores", tempos):
        gravar(formato_longo(cursos), "censo_indicadores")
    with K.cronometro("gravar enade", tempos):
        gravar(enade, "enade_desempenho")
        gravar(perfil, "enade_perfil_curso")
    gravar(pop, "populacao_uf", None)
    gravar(mun, "municipios", None)

    n_longo = spark.read.parquet(f"{K.SILVER}/censo_indicadores").count()
    registrar("parte2", "Tabela de cursos em formato largo (77 indicadores QT_* por linha)",
              "Despivotada em censo_indicadores (1 linha por oferta × ano × indicador); "
              + ("zeros mantidos" if MANTER_ZEROS_NO_LONGO else "nulos e zeros não geram linha"),
              "Base da tabela fato do data warehouse; mesmas regras de soma da Parte 1 (dimensões de alunos × vagas)",
              n_longo, ATUAL.get("censo"), n_longo, tabela="censo_indicadores")
    pd.DataFrame(LOG).to_csv(K.REPORTS / "log_limpeza_spark.csv", index=False)
    resumo = {t: spark.read.parquet(f"{K.SILVER}/{t}").count() for t in
              ("censo_cursos", "censo_indicadores", "enade_desempenho", "enade_perfil_curso", "populacao_uf", "municipios")}
    pd.Series(resumo, name="linhas").to_csv(K.REPORTS / "silver_linhas.csv")
    print("\n".join(f"  {k}: {v:,} linhas" for k, v in resumo.items()))
    total = resumo["censo_indicadores"] + resumo["enade_desempenho"]
    print(f"\nBase da Parte 2: {total:,} linhas (censo_indicadores + enade_desempenho)"
          + ("" if total >= 50_000_000 else "  ⚠ abaixo de 50 milhões: use MANTER_ZEROS_NO_LONGO = True"))
    print(f"Log: reports/log_limpeza_spark.csv ({len(LOG)} decisões) | tempos: {tempos}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
