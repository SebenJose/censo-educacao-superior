# Dicionário da camada Gold

Gerado por `python -m warehouse.dicionario_gold` a partir dos schemas gravados no data lake.
Diagrama: `warehouse/modelo_dimensional.png` (fonte Mermaid em `modelo_dimensional.mmd`).

## `fato_indicadores`

Fato principal. Grão: oferta de curso (curso × local × dimensão geográfica) × ano × indicador. Particionada por ano.

| Coluna | Tipo | Descrição |
|---|---|---|
| `id_oferta` | bigint | Identificador da linha tratada da Silver (oferta de curso × ano); dimensão degenerada |
| `sk_tempo` (FK) | smallint | Chave substituta: tempo |
| `sk_local` (FK) | int | Chave substituta: local |
| `sk_curso` (FK) | int | Chave substituta: curso |
| `sk_ies` (FK) | int | Chave substituta: ies |
| `sk_indicador` (FK) | smallint | Chave substituta: indicador |
| `quantidade` | int | Valor do indicador (pessoas, vagas ou inscrições). Aditiva entre locais/cursos/IES; para indicadores de natureza 'estoque' (matrículas, situação) não se soma entre anos; categorias de perfis diferentes não se somam |
| `ano` | int | Ano de referência; coluna de partição (redundante com sk_tempo, permite partition pruning) |

## `fato_enade`

Fato do ENADE. Grão: um inscrito em um ano de prova. Particionada por ano.

| Coluna | Tipo | Descrição |
|---|---|---|
| `sk_tempo` (FK) | smallint | Chave substituta: tempo |
| `sk_local` (FK) | int | Chave substituta: local |
| `sk_curso` (FK) | int | Chave substituta: curso |
| `sk_ies` (FK) | int | Chave substituta: ies |
| `co_curso` | int | Código: curso |
| `co_grupo` | int | Código: grupo |
| `ds_modalidade_enade` | string | Descrição decodificada: modalidade enade |
| `ds_presenca` | string | Descrição decodificada: presenca |
| `fl_presente` | boolean | Inscrito presente (TP_PRES = 555) |
| `fl_nota_valida` | boolean | Presente, prova válida e nota geral informada |
| `nt_ger` | double | Nota geral do ENADE (0–100); não aditiva |
| `nt_fg` | double | Nota de formação geral (0–100); não aditiva |
| `nt_ce` | double | Nota do componente específico (0–100); não aditiva |
| `ano` | int | Ano de referência; coluna de partição (redundante com sk_tempo, permite partition pruning) |

## `dim_tempo`

Ano de referência do Censo/ENADE.

| Coluna | Tipo | Descrição |
|---|---|---|
| `sk_tempo` (PK) | smallint | Chave substituta: tempo |
| `ano` | smallint | Ano de referência; coluna de partição (redundante com sk_tempo, permite partition pruning) |
| `quadrienio` | string | Agrupamento de 4 anos (2009–2012, …) |
| `fl_pandemia` | boolean | Ano de pandemia (2020, 2021) |
| `fl_censo_demografico` | boolean | Ano de Censo Demográfico (2010, 2022) |
| `fl_ano_enade` | boolean | Ano com microdados do ENADE no projeto |
| `dt_inicio_ano` | date | Data de 1º de janeiro do ano |

## `dim_local`

Local de oferta: município (IBGE), UF e região; linhas especiais para EAD nível Brasil, exterior e não informado.

| Coluna | Tipo | Descrição |
|---|---|---|
| `sk_local` (PK) | int | Chave substituta: local |
| `tipo_local` | string | Município | UF sem município | EAD – nível Brasil | Exterior | Não informado |
| `co_municipio` | int | Código: municipio |
| `no_municipio` | string | Nome: municipio |
| `in_capital` | boolean | Indicador 0/1: capital |
| `co_uf` | int | Código: uf |
| `sg_uf` | string | Sigla: uf |
| `no_uf` | string | Nome: uf |
| `no_regiao` | string | Nome: regiao |
| `fl_municipio_ibge` | boolean | Município existe na tabela do IBGE |

## `dim_curso`

Curso de graduação (classificação CINE, grau, modalidade). Versionada: nova linha quando os atributos mudam (SCD 2); -1 = não casou com o Censo.

| Coluna | Tipo | Descrição |
|---|---|---|
| `sk_curso` (PK) | int | Chave substituta: curso |
| `co_curso` | int | Código: curso |
| `no_curso` | string | Nome: curso |
| `co_cine_rotulo` | string | Código: cine rotulo |
| `no_cine_rotulo` | string | Nome: cine rotulo |
| `co_cine_area_geral` | string | Código: cine area geral |
| `no_cine_area_geral` | string | Nome: cine area geral |
| `co_cine_area_especifica` | string | Código: cine area especifica |
| `no_cine_area_especifica` | string | Nome: cine area especifica |
| `tp_grau_academico` | tinyint | Código de tipo (INEP): grau academico |
| `ds_grau_academico` | string | Descrição decodificada: grau academico |
| `tp_modalidade_ensino` | tinyint | Código de tipo (INEP): modalidade ensino |
| `ds_modalidade_ensino` | string | Descrição decodificada: modalidade ensino |
| `in_gratuito` | tinyint | Indicador 0/1: gratuito |
| `ano_inicio` | int | Primeiro ano em que a versão aparece |
| `ano_fim` | int | Último ano em que a versão aparece |

## `dim_ies`

Instituição de ensino superior (categoria administrativa, rede, organização). Versionada (SCD 2); -1 = não casou com o Censo.

| Coluna | Tipo | Descrição |
|---|---|---|
| `sk_ies` (PK) | int | Chave substituta: ies |
| `co_ies` | int | Código: ies |
| `tp_categoria_administrativa` | tinyint | Código de tipo (INEP): categoria administrativa |
| `ds_categoria_administrativa` | string | Descrição decodificada: categoria administrativa |
| `tp_rede` | tinyint | Código de tipo (INEP): rede |
| `ds_rede` | string | Descrição decodificada: rede |
| `tp_organizacao_academica` | tinyint | Código de tipo (INEP): organizacao academica |
| `ds_organizacao_academica` | string | Descrição decodificada: organizacao academica |
| `ano_inicio` | int | Primeiro ano em que a versão aparece |
| `ano_fim` | int | Último ano em que a versão aparece |

## `dim_indicador`

Os 76 indicadores QT_* do INEP descritos por fluxo, tipo de perfil e categoria.

| Coluna | Tipo | Descrição |
|---|---|---|
| `sk_indicador` (PK) | smallint | Chave substituta: indicador |
| `codigo` | string | Código do indicador (nome da coluna QT_* do INEP em minúsculas) |
| `fluxo` | string | Ingressantes, Matrículas, Concluintes, Situação do vínculo, Vagas ou Inscritos |
| `tipo_perfil` | string | Total, Sexo, Turno, Faixa etária, Cor/raça, Programa, Forma de ingresso, Escola de origem, ... |
| `categoria` | string | Categoria dentro do perfil (ex.: Feminino, 18 a 24, Parda) |
| `natureza` | string | estoque (fotografia do ano, semiaditiva no tempo) ou fluxo (aditiva no tempo) |
| `fl_perfil_exaustivo` | boolean | true se as categorias do perfil somam o total (sexo, turno, faixa etária, cor/raça) |
| `descricao` | string | descricao |

## `ref_populacao_uf`

População residente por UF e ano (IBGE), para as taxas por 100 mil habitantes.

| Coluna | Tipo | Descrição |
|---|---|---|
| `ano` | int | Ano de referência; coluna de partição (redundante com sk_tempo, permite partition pruning) |
| `co_uf` | int | Código: uf |
| `sg_uf` | string | Sigla: uf |
| `no_regiao` | string | Nome: regiao |
| `populacao` | bigint | População residente (pessoas) |
| `origem` | string | censo, estimativa ou interpolação linear |

## `agg_brasil_ano`

Agregado: ano × modalidade × rede (cursos, vagas, inscritos, ingressantes, matrículas, concluintes).

| Coluna | Tipo | Descrição |
|---|---|---|
| `ano` | int | Ano de referência; coluna de partição (redundante com sk_tempo, permite partition pruning) |
| `ds_modalidade_ensino` | string | Descrição decodificada: modalidade ensino |
| `ds_rede` | string | Descrição decodificada: rede |
| `n_cursos` | bigint | Contagem: cursos |
| `qt_vagas` | bigint | Quantidade: vagas |
| `qt_inscritos` | bigint | Quantidade: inscritos |
| `qt_ing` | bigint | Quantidade: ing |
| `qt_mat` | bigint | Quantidade: mat |
| `qt_conc` | bigint | Quantidade: conc |
| `qt_desvinculado` | bigint | Quantidade: desvinculado |
| `qt_trancada` | bigint | Quantidade: trancada |

## `agg_uf_ano`

Agregado: ano × UF com população e taxas por 100 mil hab., ranking e média móvel de 3 anos.

| Coluna | Tipo | Descrição |
|---|---|---|
| `ano` | int | Ano de referência; coluna de partição (redundante com sk_tempo, permite partition pruning) |
| `co_uf` | tinyint | Código: uf |
| `sg_uf` | string | Sigla: uf |
| `no_regiao` | string | Nome: regiao |
| `populacao` | bigint | População residente (pessoas) |
| `origem_populacao` | string | origem populacao |
| `qt_ing` | bigint | Quantidade: ing |
| `qt_mat` | bigint | Quantidade: mat |
| `qt_conc` | bigint | Quantidade: conc |
| `qt_mat_presencial` | bigint | Quantidade: mat presencial |
| `qt_mat_ead` | bigint | Quantidade: mat ead |
| `qt_mat_publica` | bigint | Quantidade: mat publica |
| `tx_mat_100mil` | double | Taxa por 100 mil habitantes: mat 100mil |
| `tx_ing_100mil` | double | Taxa por 100 mil habitantes: ing 100mil |
| `tx_mat_presencial_100mil` | double | Taxa por 100 mil habitantes: mat presencial 100mil |
| `tx_mat_publica_100mil` | double | Taxa por 100 mil habitantes: mat publica 100mil |
| `pct_mat_ead` | double | Proporção: mat ead |
| `rank_tx_mat` | int | Posição da UF no ano pela taxa de matrículas |
| `tx_mat_100mil_mm3` | double | Média móvel de 3 anos da taxa de matrículas por 100 mil hab. |

## `agg_perfil_ingressantes`

Agregado: ano × rede × modalidade com a composição dos ingressantes.

| Coluna | Tipo | Descrição |
|---|---|---|
| `ano` | int | Ano de referência; coluna de partição (redundante com sk_tempo, permite partition pruning) |
| `ds_rede` | string | Descrição decodificada: rede |
| `ds_modalidade_ensino` | string | Descrição decodificada: modalidade ensino |
| `qt_ing` | bigint | Quantidade: ing |
| `qt_ing_fem` | bigint | Quantidade: ing fem |
| `qt_ing_ppi` | bigint | Quantidade: ing ppi |
| `qt_ing_branca` | bigint | Quantidade: ing branca |
| `qt_ing_cor_nd` | bigint | Quantidade: ing cor nd |
| `qt_ing_25_mais` | bigint | Quantidade: ing 25 mais |
| `qt_ing_18_24` | bigint | Quantidade: ing 18 24 |
| `qt_ing_noturno` | bigint | Quantidade: ing noturno |
| `qt_ing_fies` | bigint | Quantidade: ing fies |
| `qt_ing_prouni` | bigint | Quantidade: ing prouni |
| `qt_ing_reserva_vaga` | bigint | Quantidade: ing reserva vaga |
| `qt_ing_escola_publica` | bigint | Quantidade: ing escola publica |
| `qt_ing_escola_privada` | bigint | Quantidade: ing escola privada |
| `qt_mat` | bigint | Quantidade: mat |
| `qt_mat_fies` | bigint | Quantidade: mat fies |
| `qt_mat_prouni` | bigint | Quantidade: mat prouni |

## `agg_area_ano`

Agregado: ano × área geral CINE × modalidade.

| Coluna | Tipo | Descrição |
|---|---|---|
| `ano` | int | Ano de referência; coluna de partição (redundante com sk_tempo, permite partition pruning) |
| `no_cine_area_geral` | string | Nome: cine area geral |
| `ds_modalidade_ensino` | string | Descrição decodificada: modalidade ensino |
| `qt_ing` | bigint | Quantidade: ing |
| `qt_mat` | bigint | Quantidade: mat |
| `qt_conc` | bigint | Quantidade: conc |

## `agg_enade_resumo`

Agregado: ano × rede × modalidade × área com distribuição das notas do ENADE.

| Coluna | Tipo | Descrição |
|---|---|---|
| `ano` | int | Ano de referência; coluna de partição (redundante com sk_tempo, permite partition pruning) |
| `ds_rede` | string | Descrição decodificada: rede |
| `ds_modalidade_enade` | string | Descrição decodificada: modalidade enade |
| `no_cine_area_geral` | string | Nome: cine area geral |
| `n_inscritos` | bigint | Contagem: inscritos |
| `n_notas_validas` | bigint | Contagem: notas validas |
| `nt_ger_media` | double | Nota: ger media |
| `nt_ger_dp` | double | Nota: ger dp |
| `nt_ger_quantis` | array<double> | Nota: ger quantis |

## `agg_enade_curso`

Agregado: ano × curso com nota média, ausência e perfil (sexo, idade) do ENADE.

| Coluna | Tipo | Descrição |
|---|---|---|
| `ano` | int | Ano de referência; coluna de partição (redundante com sk_tempo, permite partition pruning) |
| `co_curso` | int | Código: curso |
| `n_inscritos` | bigint | Contagem: inscritos |
| `n_notas_validas` | bigint | Contagem: notas validas |
| `tx_ausencia` | decimal(6,5) | Taxa por 100 mil habitantes: ausencia |
| `nt_ger_media` | double | Nota: ger media |
| `nt_fg_media` | double | Nota: fg media |
| `nt_ce_media` | double | Nota: ce media |
| `co_ies` | int | Código: ies |
| `co_grupo` | int | Código: grupo |
| `ds_rede` | string | Descrição decodificada: rede |
| `ds_modalidade_enade` | string | Descrição decodificada: modalidade enade |
| `no_cine_area_geral` | string | Nome: cine area geral |
| `co_uf_curso` | tinyint | Código: uf curso |
| `no_regiao` | string | Nome: regiao |
| `pct_fem` | double | Proporção: fem |
| `idade_media` | double | idade media |
| `idade_mediana` | double | idade mediana |
| `qt_mat_censo` | bigint | Quantidade: mat censo |
| `qt_ing_censo` | bigint | Quantidade: ing censo |

## `agg_painel`

Agregado do painel: ano × UF × modalidade × rede (pequeno e completo; recebe os filtros do Streamlit).

| Coluna | Tipo | Descrição |
|---|---|---|
| `ano` | int | Ano de referência; coluna de partição (redundante com sk_tempo, permite partition pruning) |
| `sg_uf` | string | Sigla: uf |
| `no_uf` | string | Nome: uf |
| `no_regiao` | string | Nome: regiao |
| `ds_modalidade_ensino` | string | Descrição decodificada: modalidade ensino |
| `ds_rede` | string | Descrição decodificada: rede |
| `qt_ing` | bigint | Quantidade: ing |
| `qt_mat` | bigint | Quantidade: mat |
| `qt_conc` | bigint | Quantidade: conc |
| `qt_desvinculado` | bigint | Quantidade: desvinculado |
| `qt_ing_fem` | bigint | Quantidade: ing fem |
| `qt_mat_fem` | bigint | Quantidade: mat fem |
| `qt_ing_ppi` | bigint | Quantidade: ing ppi |
| `qt_ing_25_mais` | bigint | Quantidade: ing 25 mais |
| `populacao` | bigint | População residente (pessoas) |
