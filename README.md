# Ensino superior no Brasil (2009–2024): Censo da Educação Superior + ENADE + IBGE

Projeto em duas partes sobre os microdados do INEP, integrados à população e à malha territorial do IBGE.

- **Parte 1**: coleta → análise exploratória → limpeza/tratamento → visualizações (DuckDB, pandas). Seções abaixo.
- **Parte 2**: a mesma base em ambiente de Big Data. HDFS + Spark em arquitetura medalhão, data warehouse
  (esquema estrela) na Gold, publicação no Supabase (PostgreSQL) e no MongoDB Atlas, painel Streamlit e testes de
  desempenho. Ver [Parte 2](#parte-2--big-data-data-warehouse-e-painel).

## Perguntas de pesquisa
1. Como evoluíram ingressantes e matrículas de graduação entre 2009 e 2024, e quanto desse crescimento veio do EAD?
2. Como o acesso (matrículas por 100 mil habitantes) varia entre UFs e regiões, e a desigualdade regional diminuiu?
3. Qual o peso da rede privada e dos programas federais (FIES, PROUNI) no acesso, e como isso mudou?
4. O perfil do ingressante mudou (sexo, cor/raça, idade 25+, escola pública)?
5. O desempenho no ENADE difere entre rede (pública × privada), modalidade (presencial × EAD) e área?

## Fontes
| Fonte | Conteúdo | Recorte | Acesso |
|---|---|---|---|
| INEP – Censo da Educação Superior | Cursos de graduação (vagas, inscritos, ingressantes, matrículas, concluintes, perfil) | 2009–2024 | [microdados](https://www.gov.br/inep/pt-br/acesso-a-informacao/dados-abertos/microdados/censo-da-educacao-superior) |
| INEP – ENADE | Notas e presença por inscrito; perfil (sexo, idade) por curso | 2017, 2018, 2019, 2021, 2023 | [microdados](https://www.gov.br/inep/pt-br/acesso-a-informacao/dados-abertos/microdados/enade) |
| IBGE – SIDRA | População residente por UF (estimativas 6579; Censos 2010 e 2022) | 2009–2024 | API SIDRA |
| IBGE – Localidades / Malhas | Tabela de municípios; malha das UFs (GeoJSON) | atual | API servicodados.ibge.gov.br |

Licença: dados abertos do Governo Federal, uso livre com citação da fonte.
Volume: cerca de 3,85 milhões de linhas de cursos no Censo e 2,42 milhões de inscritos no ENADE
(6,27 milhões de linhas analisadas; 13,6 milhões contando todos os arquivos coletados).

## Estrutura
```
data/
  bronze/   dados brutos convertidos para Parquet, particionados por ano (não versionado)
  silver/   base tratada, Parquet particionado por ano (não versionado)
  gold/     tabelas agregadas que respondem às perguntas (versionado, ~1,6 MB)
notebooks/
  censo_educacao_superior.ipynb   coleta, EDA, log de limpeza, visualizações e números-chave
src/
  config.py    caminhos, recorte e URLs
  coleta.py    download com repetição, verificação de arquivos já baixados, conversão para Parquet, metadados, benchmark
  limpeza.py   bronze → silver, gravando cada decisão em reports/log_limpeza.csv
  gold.py      silver → gold, com validação dos totais contra os números oficiais do INEP
  dicionario.py        gera o dicionário de dados da silver (reports/dicionario_dados.csv e .md)
  montar_notebook.py   gera o notebook: python src/montar_notebook.py . (depois executar com nbconvert)
reports/
  metadados_coleta.csv        URL, data, MD5, linhas/colunas, tamanho CSV × Parquet por arquivo
  benchmark_csv_parquet.csv   tempo de leitura e tamanho CSV × Parquet
  log_limpeza.csv             problema · decisão · justificativa · linhas afetadas
  dicionario_dados.csv / .md  dicionário de dados: variável, nome original, tipo, descrição, domínio, % nulos
  ficha_proposta.pdf          ficha da semana 1: tema, fontes, recorte, perguntas e estimativa de volume
  relatorio.pdf               relatório final da Etapa 1 (máx. 10 páginas, padrão UTFPR)
  relatorio_partes_1_2.pdf    relatório integrado das Partes 1 e 2 (18 páginas, padrão UTFPR)
  figuras/                    PNGs das visualizações
certs/       bundle de certificados para o download.inep.gov.br (ver abaixo)
```

## Como reproduzir
Requer Python 3.12 e cerca de 8 GB de RAM livre. O DuckDB é limitado a 4 GB e grava o excedente em `data/_duckdb_tmp`.
São cerca de 1 GB de download e 4 GB de disco durante a coleta.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python src/coleta.py --benchmark   # bronze + reports/metadados_coleta.csv + benchmark (≈ 15–30 min, depende da rede)
python src/limpeza.py              # silver + reports/log_limpeza.csv (≈ 3–5 min)
python src/gold.py                 # gold (segundos)
python src/dicionario.py           # dicionário de dados (segundos)
jupyter nbconvert --to notebook --execute --inplace notebooks/censo_educacao_superior.ipynb
```

Opções da coleta: `--so-download` só baixa os ZIPs; `--manter-csv` mantém os CSVs extraídos;
`--so-benchmark` refaz só o benchmark sobre CSVs mantidos; `--so-malha` baixa só a malha de UFs.
A coleta pula arquivos já baixados, então pode ser interrompida e retomada.

### Observação sobre o certificado do INEP
O servidor `download.inep.gov.br` não envia o certificado intermediário (RNP ICPEdu, emitido pela GlobalSign).
Em vez de desligar a verificação TLS, `coleta.py` baixa o intermediário oficial pela URL AIA do próprio
certificado e monta um bundle em `certs/`. A verificação continua ativa.

## Principais decisões de limpeza
Lista completa em `reports/log_limpeza.csv`.
- **EAD em duas dimensões geográficas**: as linhas "somente nível Brasil" (TP_DIMENSAO = 3) ficam fora das somas de alunos
  para evitar dupla contagem. Vagas e inscritos do EAD vêm justamente dessa dimensão.
- **Categoria administrativa de 2009** (6 particular, 8 comunitária, 9 confessional): cada IES herda a categoria que declarou em 2010.
  Mapear "particular" direto para "com fins lucrativos" criava uma queda falsa de 3,4 para 2,1 milhões de matrículas.
- **Rede vazia em 2013**: derivada da categoria administrativa, relação sem exceções nos demais anos.
- **Escola de origem**: em 2009 o campo vem zerado, porque não foi coletado, e vira NULL; o percentual usa só ingressantes com origem informada.
- **Cursos sequenciais** removidos (fora do escopo de graduação). Outliers de matrícula são mantidos e marcados (regra IQR em log1p).
- **ENADE**: ausentes e eliminados ficam marcados (`fl_nota_valida`) e fora das médias; notas com vírgula convertidas para número.
- **Integração**: Censo × população IBGE pela chave UF × ano (população de 2023 interpolada); ENADE × Censo pela chave curso × ano.

Validação: as matrículas e os ingressantes da silver coincidem com os totais divulgados pelo INEP para 2019, 2022 e 2023.


---

# Parte 2 — Big Data, data warehouse e painel

**Pergunta central:** para esta base e estas consultas, quando vale a pena usar processamento distribuído, e qual
modelo de armazenamento (relacional ou de documentos) serve melhor ao consumo analítico?

**Painel:** desativado após a avaliação (para rodar localmente, veja a seção 4) · **Relatório:** `reports/relatorio_partes_1_2.pdf` · **Slides:** `apresentacao/index.html`
(abra no navegador; setas avançam, N mostra as notas)

```
INEP/IBGE ──► hdfs/ingestao.py ──► HDFS Bronze (arquivos originais, latin-1)
                                        │  spark/silver.py  (regras do log da Parte 1 em PySpark)
                                        ▼
                                   HDFS Silver (Parquet por ano; tabela longa ≥ 50 mi linhas)
                                        │  spark/gold.py    (esquema estrela + agregados)
                                        ▼
                                   HDFS Gold = data warehouse (catálogo Hive: banco dw)
                                        │  warehouse/exportar_servico.py (dimensões + recorte + agregados)
                       ┌────────────────┴────────────────┐
                       ▼                                 ▼
          Supabase (PostgreSQL, esquema dw)     MongoDB Atlas (dw_censo_superior)
                       └────────────────┬────────────────┘
                                        ▼
                             app/streamlit_app.py (painel)
```

## Estrutura acrescentada

```
docker-compose.yml, docker/   cluster: NameNode, 2 DataNodes, ResourceManager, 2 NodeManagers, Spark History, Jupyter
hdfs/        ingestao.py (Bronze no HDFS + manifesto) · verificar.py (hdfs fsck)
spark/       comum.py (sessão, caminhos) · silver.py · gold.py · validar.py (confere tudo contra a Parte 1)
warehouse/   consultas.sql (10 consultas, SQL padrão) · consultas.py · comparar.py · exportar_servico.py
             modelo_dimensional.png/.mmd (diagrama) · dicionario_gold.md
supabase/    schema.sql · indices.sql · permissoes.sql · carga.py · consultas.sql · consultas.py
mongodb/     carga.py (modelo de documentos) · pipelines.py (as 10 consultas como pipelines de agregação)
benchmarks/  plano.md · executar.py · tarefas.py · resultados.csv (uma linha por execução)
analise/     visualizacoes.py (6 analíticas + 6 de desempenho)
app/         streamlit_app.py · fontes.py · requirements.txt
notebooks/   01_ingestao … 06_visualizacoes (gerados por montar_parte2.py) + o notebook da Parte 1
tests/       dados sintéticos no layout INEP e teste ponta a ponta das duas partes
```

## Como reproduzir

### 1. Subir o cluster (Docker, ~12 GB de RAM livre)

```bash
docker compose build          # 1ª vez: baixa o Hadoop e instala o PySpark (~10 min)
docker compose up -d
docker compose ps             # todos "running"
```

Interfaces: Jupyter http://localhost:8888 (token `censo`) · HDFS http://localhost:9870 · YARN http://localhost:8088 ·
Spark UI http://localhost:4040 · Spark History http://localhost:18080.
Configuração: 2 DataNodes (replicação 2, blocos de 128 MB) e 2 NodeManagers com 3,5 GB / 2 vCPUs cada
(`docker/hadoop/yarn-site.xml`); executores de 1 núcleo e 1 GB (`docker/spark/spark-defaults.conf`).
Versões: Hadoop 3.4.1, Spark 3.5.6, Java 11, Python 3.12. Com menos RAM, reduza
`yarn.nodemanager.resource.memory-mb` e `spark.executor.instances`.

### 2. Pipeline até a Gold (no terminal do contêiner)

```bash
docker compose exec jupyter bash          # entra no contêiner, já na raiz do repositório (/workspace)
python -m hdfs.ingestao                   # baixa o que faltar (funções da Parte 1) e grava a Bronze no HDFS
python -m hdfs.verificar /datalake/bronze # replicação e blocos → reports/hdfs_resumo.csv
python -m spark.silver                    # Bronze → Silver + reports/log_limpeza_spark.csv
python -m spark.gold                      # Silver → Gold (estrela, agregados, recorte, catálogo dw)
python -m spark.validar                   # compara Silver, log e agregados com a Parte 1 (precisa de data/silver e data/gold da Parte 1)
python -m warehouse.consultas             # 10 consultas no Spark SQL (Gold completa e recorte)
python -m warehouse.dicionario_gold
```

Ou execute os notebooks `01` a `03` no Jupyter.

### 3. Contas gratuitas e camada de serviço

1. **Supabase**: crie um projeto (região São Paulo). Em *Project Settings → Database* copie a string do *pooler*
   em modo **sessão** (porta 5432) para `SUPABASE_DB_URL` no `.env`.
2. **MongoDB Atlas**: crie um cluster **M0** e, em *Database Access*, dois usuários: `carga` (*readWrite* em
   `dw_censo_superior`) e `painel` (*read*). Em *Network Access* libere o seu IP (e `0.0.0.0/0` para o Streamlit
   Community Cloud). Copie as URIs para `MONGODB_URI` e `MONGODB_URI_LEITURA`.
3. `cp .env.example .env`, preencha e rode:

```bash
python -m warehouse.exportar_servico      # data/servico/*.parquet (o mesmo conteúdo para os dois bancos)
python -m supabase.carga                  # DDL, COPY, índices, visões materializadas, usuário painel_leitura
python -m warehouse.consultas --supabase  # gera supabase/consultas.sql
python -m supabase.consultas              # 10 consultas + EXPLAIN ANALYZE (reports/explain/)
python -m mongodb.carga                   # documentos, índices compostos, tamanho (dbStats)
python -m mongodb.pipelines               # 10 pipelines + explain("executionStats")
python -m warehouse.comparar              # os 3 motores devolvem os mesmos números? → reports/validacao_consultas.csv
```

**Recorte** (o mesmo nos dois bancos): dimensões completas, agregados completos e uma amostra determinística de
cursos na fato (`pmod(xxhash64(co_curso), 10000) < limiar`, com todos os anos e UFs), dimensionada para
~1,2 milhão de linhas (`RECORTE_LINHAS_ALVO`). Regra e números em `reports/recorte_servico.json`;
tamanhos ocupados em `reports/servico_tamanhos.csv`. Meta: no máximo ~400 MB por serviço.

### 4. Painel Streamlit

```bash
cp .streamlit/secrets.toml.example .streamlit/secrets.toml   # usuários somente leitura
pip install -r app/requirements.txt
streamlit run app/streamlit_app.py
```

- **Streamlit Community Cloud** (link permanente): *New app* → este repositório → arquivo `app/streamlit_app.py`
  → em *Advanced settings → Secrets* cole o conteúdo do `secrets.toml`.
- **Ngrok** (alternativa): `streamlit run app/streamlit_app.py` e, em outro terminal, `ngrok http 8501`.

O painel tem seletor Supabase × MongoDB, filtros de período, região/UF, modalidade e rede aplicados na consulta
(WHERE / `$match`), abas de visão geral, análises (com mapa) e desempenho, tempo de resposta de cada consulta,
`st.cache_data` (ttl de 10 min) e conexões em `st.cache_resource`. O Supabase gratuito pausa depois de 7 dias
sem uso: abra o painel na véspera da apresentação.

### 5. Testes de desempenho

```bash
python -m benchmarks.executar preparar
python -m benchmarks.executar todos       # E1–E12; horas no conjunto real
```

Plano e protocolo em `benchmarks/plano.md`; resumo no notebook 05; gráficos no notebook 06.

## Decisões da Parte 2

- **Volume (≥ 50 milhões de linhas).** Desde 2022 o INEP publica o Censo agregado por curso. A Silver ganhou
  `censo_indicadores`, a tabela de cursos em formato longo (uma linha por oferta × ano × indicador `QT_*`, nulos
  e zeros não geram linha), que também é a base natural da tabela fato. Se a contagem ficar abaixo de 50 mi,
  `MANTER_ZEROS_NO_LONGO = True` em `spark/silver.py`.
- **Mesmas regras da Parte 1.** `spark/silver.py` importa as colunas, rótulos e textos do log de `src/limpeza.py`;
  `spark/validar.py` compara somas, flags, linhas afetadas por decisão e os agregados com a Parte 1.
  Única diferença conhecida: quando um curso declara atributos diferentes em ofertas distintas, a Parte 1 usa
  `any_value` (escolha arbitrária do DuckDB) e a Parte 2 uma escolha determinística (menor código / primeiro não nulo).
- **Bronze fiel.** Arquivos originais (latin-1, `;`) copiados byte a byte; data de ingestão e origem no manifesto.
  Leitura com `StructType` montado a partir do cabeçalho de cada ano (o layout muda e o CSV do Spark aplica o
  schema por posição).
- **Partição por ano** na Silver e nas fatos: 16 valores, filtro presente em quase todas as consultas.
- **Gold como DW.** Dimensões versionadas (curso e IES mudam de atributos ao longo dos anos) com linha -1 para
  "não casou com o Censo"; `dim_indicador` descreve fluxo, perfil, categoria e natureza (estoque × fluxo).
- **Modelo de documentos.** Uma oferta × ano por documento, com as dimensões embutidas e os ~30 indicadores
  num subdocumento: ~30× menos documentos que a fato longa e nenhum `$lookup` nas consultas; a população é
  referenciada. As 10 consultas usam só operadores disponíveis no M0.

## Testes sem cluster e sem nuvem

`tests/sintetico.py` gera ZIPs e JSONs no layout do INEP/IBGE, com os problemas de qualidade que o log trata.
Sobre eles rodam a Parte 1 (`python -m tests.rodar_parte1`) e a Parte 2 em modo local
(`DATALAKE=file://$PWD/data/datalake SPARK_MASTER=local[2]`). Resultado no desenvolvimento:
Silver 516/516 verificações iguais à Parte 1, log 35/35, agregados 62/62, estrela × agregados 30/30 e as
10 consultas iguais no Spark SQL, no PostgreSQL 16 e no MongoDB simulado com mongomock (20/20); o cluster Docker e os serviços em nuvem não puderam ser testados no ambiente de desenvolvimento.
