"""Gera os notebooks da Parte 2 (01_ingestao … 06_visualizacoes).

    python notebooks/montar_parte2.py
    # depois, no Jupyter do cluster: executar em ordem (ou jupyter nbconvert --execute --inplace notebooks/0*.ipynb)
"""
from __future__ import annotations

from pathlib import Path

import nbformat as nbf

AQUI = Path(__file__).resolve().parent
md, code = nbf.v4.new_markdown_cell, nbf.v4.new_code_cell

SETUP = """import os, sys, json
from pathlib import Path
RAIZ = Path.cwd().parent if Path.cwd().name == "notebooks" else Path.cwd()
os.chdir(RAIZ); sys.path.insert(0, str(RAIZ))
import pandas as pd
from IPython.display import Image, Markdown, display
pd.set_option("display.max_columns", 40); pd.set_option("display.width", 200)
from spark import comum as K
print("DATALAKE =", K.DATALAKE, "| SPARK_MASTER =", os.environ.get("SPARK_MASTER", "local[*]"))"""


def nb(nome: str, celulas: list) -> None:
    n = nbf.v4.new_notebook()
    n.cells = celulas
    n.metadata["kernelspec"] = {"name": "python3", "display_name": "Python 3", "language": "python"}
    nbf.write(n, AQUI / f"{nome}.ipynb")
    print(f"  {nome}.ipynb")


def main() -> None:
    nb("01_ingestao", [
        md("# 01 — Ambiente e ingestão na camada Bronze\n\n"
           "Parte 2 do projeto: a base da Parte 1 (Censo da Educação Superior + ENADE + IBGE) passa a ser armazenada no "
           "**HDFS** e processada com **Spark**, em arquitetura medalhão (Bronze → Silver → Gold).\n\n"
           "**Ambiente**: `docker-compose.yml` sobe 1 NameNode, 2 DataNodes (replicação 2), 1 ResourceManager, "
           "2 NodeManagers (3,5 GB e 2 vCPUs cada), o History Server do Spark e este Jupyter. Todos usam a mesma imagem "
           "(`docker/Dockerfile`): Hadoop 3.4.1, Spark 3.5 (PySpark), Java 11, Python 3.12."),
        code(SETUP),
        md("## 1. Configuração efetiva do cluster\nRegistrada para o relatório e repetida em cada linha de benchmark."),
        code("""spark = K.sessao("01-ingestao")
info = K.info_cluster(spark)
if K.eh_hdfs(K.DATALAKE):
    import subprocess
    rel = subprocess.run(["yarn", "node", "-list", "-showDetails"], capture_output=True, text=True).stdout
    info["nos_yarn"] = rel.count("RUNNING")
    print(subprocess.run(["hdfs", "dfsadmin", "-report"], capture_output=True, text=True).stdout[:1500])
pd.Series(info).to_frame("valor")"""),
        md("## 2. Ingestão: ZIPs oficiais → HDFS Bronze\n"
           "O script `hdfs/ingestao.py` reaproveita as funções de download da Parte 1 (repetição, verificação de arquivos "
           "já baixados, certificado do INEP) e copia **byte a byte** os arquivos de dados de dentro de cada ZIP para "
           "`/datalake/bronze/<tabela>/ano=AAAA/`. A Bronze nunca é alterada: a data de ingestão e o arquivo de origem "
           "ficam em `_ingestao.json` (por partição) e em `_manifesto.csv`."),
        code("""from hdfs import ingestao
ingestao.main(["--sem-download"] if os.environ.get("SEM_DOWNLOAD") else [])
manifesto = pd.read_csv(K.REPORTS / "manifesto_bronze.csv")
manifesto.groupby("tabela").agg(arquivos=("caminho", "count"), mb=("bytes", lambda b: round(b.sum() / 2**20, 1)))"""),
        md("## 3. Replicação e distribuição dos blocos (`hdfs fsck`)"),
        code("""if K.eh_hdfs(K.DATALAKE):
    from hdfs import verificar
    verificar.main(["/datalake/bronze"])
    display(pd.read_csv(K.REPORTS / "hdfs_resumo.csv").T)
else:
    print("DATALAKE local: fsck só faz sentido no HDFS do cluster")"""),
        md("## 4. Volume\nA base usada na Parte 2 precisa de pelo menos 50 milhões de linhas. Ela vem do formato longo da "
           "tabela de cursos (`censo_indicadores`, criado no notebook 02) somado aos inscritos do ENADE. "
           "A contagem final aparece em `reports/silver_linhas.csv` depois do notebook 02."),
        code("""brutos = manifesto.assign(mb=manifesto.bytes / 2**20)
print(f"Bronze: {len(brutos)} arquivos, {brutos.mb.sum():,.0f} MB (sem réplicas)")
arq = K.REPORTS / "silver_linhas.csv"
if arq.exists():
    display(pd.read_csv(arq, index_col=0))"""),
    ])

    nb("02_silver", [
        md("# 02 — Processamento com Spark e camada Silver\n\n"
           "O pipeline de limpeza da Parte 1 (`src/limpeza.py`, DuckDB) foi reescrito em PySpark (`spark/silver.py`). "
           "As listas de colunas, os rótulos e os textos do log vêm do próprio `limpeza.py`, então as duas versões "
           "aplicam exatamente as mesmas decisões."),
        code(SETUP),
        code("""spark = K.sessao("02-silver")
from spark import silver as S"""),
        md("## 1. Schema explícito × inferência\n"
           "O layout do INEP muda entre anos e o leitor CSV do Spark aplica o schema por posição. Por isso cada arquivo "
           "é lido com um `StructType` montado do próprio cabeçalho (todas as colunas como texto na leitura fiel, ou "
           "tipadas pela regra do prefixo), e os anos são unidos por nome. A inferência (`inferSchema=True`) exige uma "
           "passada extra pelos dados."),
        code("""import time
tempos = {}
S.ler_bronze(spark, "censo_cursos").limit(1).count()  # aquecimento (JVM, listagem de arquivos)
for modo, kw in [("explícito (texto)", {}), ("explícito (tipado)", {"tipado": True}), ("inferência", {"inferir": True})]:
    t0 = time.perf_counter()
    n = S.ler_bronze(spark, "censo_cursos", **kw).count()
    tempos[modo] = round(time.perf_counter() - t0, 2)
print(f"{n:,} linhas"); pd.Series(tempos, name="segundos")"""),
        md("Exemplo do `StructType` explícito (primeiras colunas do arquivo mais recente):"),
        code("""arq = S.listar_arquivos(spark, f"{K.BRONZE}/censo_cursos")[-1]
S.esquema_explicito(S.cabecalho(spark, arq), tipado=True).fields[:12]"""),
        md("## 2. Pipeline completo Bronze → Silver\n"
           "Implementa todas as decisões do log da Parte 1. As transformações usam a **DataFrame API** (limpeza do Censo "
           "e do ENADE), o **Spark SQL** (priorização e interpolação da população) e **funções de janela** (duplicados "
           "de chave, interpolação, deduplicação do ENADE). Integração com o IBGE por **broadcast join**."),
        code("S.main()"),
        code("""log = pd.read_csv(K.REPORTS / "log_limpeza_spark.csv")
log[["etapa", "problema", "decisao", "linhas_afetadas", "linhas_antes", "linhas_depois"]]"""),
        md("## 3. Chave de partição\nA Silver é particionada por **ano**: 16 valores (cardinalidade baixa, arquivos "
           "grandes), e praticamente toda consulta filtra ou agrupa por ano. Particionar também por UF geraria 16 × 28 "
           "pastas pequenas e desbalanceadas (o EAD concentra ofertas em poucas UFs), o que piora a leitura."),
        code("""K.contar_por_particao(spark, f"{K.SILVER}/censo_indicadores")"""),
        md("## 4. Validação contra a Parte 1\nContagem por partição, nulos por coluna e comparação das somas e do log "
           "com a base tratada da Parte 1 (`data/silver`, DuckDB). Os números devem bater."),
        code("""from spark import validar
validar.qualidade_silver(spark)
for nome, df in [("silver", validar.comparar_silver(spark)), ("log", validar.comparar_log())]:
    if df is not None:
        print(f"{nome}: {int(df.ok.sum())}/{len(df)} verificações batem")
        display(df[~df.ok].head(10))"""),
        md("## 5. Plano de execução e broadcast join\n`explain()` da agregação de matrículas por UF com a população. "
           "Com broadcast aparece `BroadcastHashJoin` (sem shuffle da tabela grande); forçando "
           "`autoBroadcastJoinThreshold=-1` o plano vira `SortMergeJoin` com `Exchange` dos dois lados. "
           "Os estágios podem ser vistos na Spark UI (porta 4040) e no History Server (porta 18080)."),
        code("""from pyspark.sql import functions as F
c = spark.read.parquet(f"{K.SILVER}/censo_cursos").filter("fl_conta_alunos")
pop = spark.read.parquet(f"{K.SILVER}/populacao_uf")
consulta = c.join(F.broadcast(pop), ["co_uf", "ano"]).groupBy("ano", "co_uf").agg(F.sum("qt_mat").alias("qt_mat"))
consulta.explain(mode="formatted")"""),
        code("""spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
c.join(pop, ["co_uf", "ano"]).groupBy("ano", "co_uf").agg(F.sum("qt_mat")).explain()
spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")
print("Spark UI:", spark.sparkContext.uiWebUrl)"""),
    ])

    nb("03_gold", [
        md("# 03 — Data warehouse na camada Gold\n\n"
           "**Processo de negócio**: o fluxo de estudantes na graduação (vagas, ingresso, matrícula, conclusão e situação "
           "do vínculo) declarado pelas IES ao Censo.\n\n"
           "**Grão da fato** `fato_indicadores`: uma oferta de curso (curso × local de oferta × dimensão geográfica) × ano "
           "× indicador. **Dimensões**: tempo, local (município/UF/região), curso, IES e indicador, todas com chaves "
           "substitutas. **Medida**: `quantidade`, aditiva entre locais/cursos/IES e semiaditiva no tempo para os "
           "indicadores de estoque (matrículas). As taxas e percentuais (não aditivos) são calculados nas consultas e "
           "nos agregados. Uma segunda fato, `fato_enade` (grão: inscrito), compartilha as dimensões e tem medidas "
           "não aditivas (notas).\n\n"
           "**Onde fica o DW**: na própria Gold, em Parquet no HDFS e registrado no catálogo (Hive Metastore). "
           "Assim as tabelas são materializadas uma vez, com o mesmo particionamento, e a camada de serviço exporta delas."),
        code(SETUP),
        code("""spark = K.sessao("03-gold")
from spark import gold as G
G.main()"""),
        code("display(Image(str(RAIZ / 'warehouse' / 'modelo_dimensional.png')))"),
        code("""spark.sql("show tables in dw").toPandas()"""),
        code("""for t in ["dim_tempo", "dim_local", "dim_curso", "dim_ies", "dim_indicador"]:
    print(t); display(spark.table(f"dw.{t}").limit(3).toPandas())"""),
        md("## Validação: agregados × Parte 1 e estrela × agregados"),
        code("""from spark import validar
for nome, df in [("gold × Parte 1", validar.comparar_gold(spark)), ("estrela × agregados", validar.comparar_estrela(spark))]:
    if df is not None:
        print(f"{nome}: {int(df.ok.sum())}/{len(df)} verificações batem"); display(df[~df.ok].head(10))"""),
        md("## As 10 consultas analíticas (Spark SQL)\nArquivo `warehouse/consultas.sql`, escrito em SQL padrão: o mesmo "
           "texto roda no PostgreSQL. Rodam sobre a Gold completa e sobre o recorte da camada de serviço."),
        code("""from warehouse import consultas as Q
Q.main([])
for nome, q in Q.carregar().items():
    display(Markdown(f"**{nome} — {q['titulo']}**"))
    display(pd.read_csv(K.REPORTS / "consultas" / f"{nome}_spark_completo.csv").head(8))"""),
        code("""from warehouse import dicionario_gold
dicionario_gold.main()
print(json.loads((K.REPORTS / "recorte_servico.json").read_text()))"""),
    ])

    nb("04_supabase_mongodb", [
        md("# 04 — Data warehouse em nuvem: Supabase e MongoDB Atlas\n\n"
           "A Gold é publicada em dois bancos gerenciados com modelos diferentes. Como os planos gratuitos têm "
           "~500 MB, os dois recebem **o mesmo conteúdo**: dimensões completas, um **recorte** da fato (amostra "
           "determinística de cursos: `pmod(xxhash64(co_curso), 10000) < limiar`, com todos os anos e UFs) e os "
           "agregados completos (usados pelo painel).\n\n"
           "Credenciais em `.env` (modelo em `.env.example`). Sem credenciais, as células dos bancos são puladas."),
        code(SETUP),
        code("""from warehouse import exportar_servico
exportar_servico.main()
print(json.loads((K.REPORTS / "recorte_servico.json").read_text()))"""),
        md("## Supabase (PostgreSQL): esquema estrela no esquema `dw`\n`supabase/schema.sql` (DDL), carga por `COPY`, "
           "depois `supabase/indices.sql` (PK/FK, índices, visões materializadas) e `supabase/permissoes.sql` "
           "(usuário `painel_leitura`, só SELECT)."),
        code("""from supabase.carga import carregar_env
carregar_env()
TEM_PG, TEM_MONGO = bool(os.environ.get("SUPABASE_DB_URL")), bool(os.environ.get("MONGODB_URI"))
if TEM_PG:
    from supabase import carga as PC, consultas as PQ
    from warehouse.consultas import gerar_supabase
    PC.main(); gerar_supabase(); PQ.main()
else:
    print("SUPABASE_DB_URL não definido — pulando")"""),
        code("""if TEM_PG:
    print((K.REPORTS / "explain" / "Q02_postgres.txt").read_text()[:3000])"""),
        md("## MongoDB Atlas: modelo de documentos\n`fatos_cursos` tem um documento por oferta × ano com tempo, local, curso "
           "e IES **embutidos** e os indicadores no subdocumento `ind`. A população é **referenciada** (`$lookup` pela "
           "chave `ano-co_uf`) porque muda por UF × ano e é compartilhada por milhares de ofertas. Os agregados viram "
           "coleções próprias."),
        code("""if TEM_MONGO:
    from mongodb import carga as MC, pipelines as MP
    MC.main(); MP.main()
    db = MP.conectar(leitura=False)
    display(db.fatos_cursos.find_one({}, {"_id": 1, "tempo": 1, "local": 1, "curso": 1, "ies": 1, "chave_pop": 1}))
    print(json.loads((K.REPORTS / "explain" / "mongodb_indices.json").read_text()))
else:
    print("MONGODB_URI não definido — pulando")"""),
        md("## Os mesmos números nos três motores"),
        code("""from warehouse import comparar
comparar.main()"""),
        md("## Tamanho ocupado e comparação dos modelos"),
        code("""arq = K.REPORTS / "servico_tamanhos.csv"
if arq.exists():
    t = pd.read_csv(arq); t["MB"] = (t.bytes_total / 2**20).round(1)
    display(t[t.tipo == "banco"][["servico", "objeto", "MB"]]); display(t[t.tipo != "banco"].head(20))"""),
        md("| | Spark SQL (Gold no HDFS) | Supabase (PostgreSQL) | MongoDB Atlas |\n|---|---|---|---|\n"
           "| Modelagem | Estrela em Parquet particionado | Estrela normalizada com PK/FK e índices | Fato desnormalizada (dimensões embutidas, indicadores em subdocumento) + agregados |\n"
           "| Linguagem | SQL (ANSI) | SQL (ANSI) — o mesmo arquivo de consultas | Pipelines de agregação ($match, $group, $facet, $lookup) |\n"
           "| Facilidade das 10 consultas | Alta | Alta (nenhuma alteração) | Média: NULL × 0 em somas filtradas, ranking e desvio-padrão exigiram reescrita |\n"
           "| Tamanho | ver tabela acima | ver tabela acima | ver tabela acima |\n"
           "| Tempo de carga | escrita da Gold (notebook 03) | linha E12 em resultados.csv | linha E12 em resultados.csv |\n"
           "| Limitações | precisa do cluster ligado | 500 MB, pausa após 7 dias | 512 MB (dados + índices), sem $setWindowFields em versões antigas |"),
    ])

    nb("05_benchmarks", [
        md("# 05 — Testes de desempenho\n\nPlano completo em `benchmarks/plano.md`. Cada configuração roda 1 vez fria + "
           "5 repetições; cada execução Spark/pandas/DuckDB é um processo novo (caches limpos); tempo limite de 30 min; "
           "falhas viram resultado. Tudo vai para `benchmarks/resultados.csv` (uma linha por execução).\n\n"
           "Os experimentos levam horas no conjunto real: por padrão este notebook só **lê** os resultados. Para rodar, "
           "use `RODAR = True` ou, no terminal do contêiner, `python -m benchmarks.executar preparar` e "
           "`python -m benchmarks.executar todos`."),
        code(SETUP),
        code("""RODAR = False
if RODAR:
    from benchmarks import executar
    executar.main(["preparar"])
    executar.main(["todos", "--repeticoes", "5"])"""),
        code("""r = pd.read_csv(RAIZ / "benchmarks" / "resultados.csv")
r["tempo_num"] = pd.to_numeric(r["tempo_s"], errors="coerce")
quentes = r[(r.fria.astype(str) != "True") & r.tempo_num.notna()]
resumo = (quentes.groupby(["experimento", "tecnologia", "formato", "fracao_dados", "executores", "consulta"], dropna=False)
          .agg(execucoes=("tempo_num", "size"), mediana_s=("tempo_num", "median"), dp_s=("tempo_num", "std"),
               memoria_mb=("memoria_mb", "median"), shuffle_mb=("shuffle_mb", "median")).round(3).reset_index())
resumo.to_csv(K.REPORTS / "benchmarks_resumo.csv", index=False)
resumo"""),
        md("### Execuções frias (1ª de cada configuração) e falhas"),
        code("""display(r[r.fria.astype(str) == "True"].groupby(["experimento", "tecnologia", "formato"])["tempo_num"].median().to_frame("fria_s"))
r[r.tempo_num.isna()][["experimento", "tecnologia", "formato", "fracao_dados", "tempo_s", "observacao"]]"""),
    ])

    nb("06_visualizacoes", [
        md("# 06 — Visualizações e painel\n\nSeis visualizações analíticas a partir da Gold (série 2009–2024, mapa "
           "coroplético com taxas, cruzamentos com o IBGE, distribuição das notas do ENADE e uma interativa) e seis de "
           "desempenho a partir de `benchmarks/resultados.csv`. Títulos calculados a partir dos dados."),
        code(SETUP),
        code("""from analise import visualizacoes as V
figuras = V.main()
for p in figuras:
    if p.suffix == ".png":
        display(Markdown(f"**{p.name}**")); display(Image(str(p)))"""),
        md("A visualização interativa está em `reports/figuras/p2_a7_interativo_taxa_uf.html`.\n\n"
           "## Painel Streamlit\n`app/streamlit_app.py`, publicado no Streamlit Community Cloud (ou com Ngrok, ver "
           "README). Seletor Supabase × MongoDB na barra lateral, filtros de período, região/UF, modalidade e rede "
           "aplicados na consulta ao banco, abas de visão geral, análises (com mapa) e desempenho."),
    ])


if __name__ == "__main__":
    main()
