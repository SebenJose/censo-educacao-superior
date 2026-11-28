# Plano dos testes de desempenho

Pergunta central: **para esta base e estas consultas, quando vale a pena usar processamento distribuído, e qual
modelo de armazenamento (relacional ou de documentos) serve melhor ao consumo analítico?**

## Protocolo

1. Cada configuração roda **1 vez fria** (registrada com `fria=True`, analisada à parte) + **5 repetições**;
   reportamos mediana e desvio-padrão das repetições.
2. Medidas: tempo total (`time.perf_counter`), memória máxima (RSS da árvore de processos: Python + JVM do driver),
   CPU (tempo de CPU ÷ tempo de parede), tamanho em disco e, no Spark, número de tarefas e volume de shuffle
   (API REST da Spark UI, todos os estágios da aplicação).
3. Toda medição Spark termina numa ação (`collect`, `count`, `write`), porque as transformações são preguiçosas.
4. Cada execução de E1–E8 é um **processo novo**: caches do Spark e do Python limpos. O cache de páginas do
   sistema operacional não é limpo (exigiria root nos contêineres); por isso a execução fria fica separada.
5. E9–E12 (Supabase e MongoDB Atlas): a latência de rede é medida à parte (E10: `SELECT 1` e `ping`) e o tempo de
   processamento no servidor vem de `EXPLAIN ANALYZE` e `explain("executionStats")` (E11).
6. Rodar os testes nos serviços gratuitos sempre no mesmo período do dia; regiões em `.env`
   (`SUPABASE_REGIAO`, `MONGODB_REGIAO`) vão para a coluna `observacao`.
7. Tempo limite de 30 min por execução. Falhas (memória, tempo limite, cota) são gravadas como resultado
   (`falha_memoria`, `falha_tempo_limite`, `falha`) e a configuração não é repetida.
8. Hardware: coluna `hardware` (nome, CPUs, RAM) em cada linha; configuração do cluster no notebook 01.

## Experimentos

| Id | Pergunta | Configurações | Carga de trabalho |
|---|---|---|---|
| E1 | Como o tempo cresce com o volume em cada tecnologia? | pandas, DuckDB, PySpark local, PySpark no cluster × frações 0,1 / 0,25 / 0,5 / 1,0 | filtro + join (fato longa × chaves da oferta) + agregação por ano, UF, modalidade e indicador |
| E2 | Quanto o cluster escala? | 1, 2 e 4 executores (1 núcleo, 1 GB) | E1 com a base inteira |
| E3 | Quanto custa inferir o schema? | schema explícito (texto), explícito (tipado), `inferSchema` | leitura da Bronze CSV + `count()` |
| E4 | CSV ou Parquet? | Bronze CSV latin-1 × Silver Parquet zstd | matrículas por ano; tamanho em disco |
| E5 | O particionamento por ano ajuda? | tabela longa particionada × sem partição | filtro `ano = 2023` + soma |
| E6 | Broadcast join compensa? | `broadcast()` × `autoBroadcastJoinThreshold=-1` (sort-merge) | cursos × população + taxa por UF |
| E7 | Consultar a Silver ou a Gold? | Silver larga × Gold estrela × Gold agregado | Q01 |
| E8 | Cache em memória ajuda consultas repetidas? | sem cache × `CACHE TABLE` da fato | Q01 + Q04 + Q05 seguidas |
| E9 | Qual motor responde mais rápido as 10 consultas? | Spark SQL (recorte) × Supabase × MongoDB Atlas | Q01–Q10 (mesmo recorte; tempo no cliente) |
| E10 | Quanto é só rede? | Supabase × MongoDB Atlas | `SELECT 1` × `ping` |
| E11 | Quanto é processamento no servidor? | Supabase × MongoDB Atlas | `EXPLAIN ANALYZE` × `explain("executionStats")` das 10 consultas |
| E12 | Quanto custa carregar? | Supabase (COPY) × MongoDB (insert_many em lotes) | carga completa da camada de serviço |

## Como rodar

```bash
# no contêiner jupyter (docker compose exec jupyter bash), na raiz do repositório
python -m benchmarks.executar preparar        # amostras da tabela longa, cópia sem partição (uma vez)
python -m benchmarks.executar E1 E2 E3 E4 E5 E6 E7 E8
python -m benchmarks.executar E9 E10 E11 E12  # precisa do .env com Supabase e MongoDB
```

Resultados: `benchmarks/resultados.csv` (uma linha por execução); resumo e gráficos nos notebooks 05 e 06.
