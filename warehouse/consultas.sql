-- =====================================================================================
-- 10 consultas analíticas sobre o data warehouse (esquema dw)
--
-- Escritas em SQL padrão (FILTER, funções de janela, CTEs) que roda sem alteração no
-- Spark SQL e no PostgreSQL. Os marcadores {fato} e {fato_enade} são trocados pela tabela
-- fato completa ou pelo recorte da camada de serviço (warehouse/consultas.py).
-- Divisões usam 100.0/100000.0 para não cair em divisão inteira no PostgreSQL.
-- =====================================================================================

-- name: Q01
-- titulo: Ingressantes e matrículas por ano e modalidade (P1)
select t.ano, c.ds_modalidade_ensino,
       sum(f.quantidade) filter (where i.codigo = 'qt_ing') as qt_ing,
       sum(f.quantidade) filter (where i.codigo = 'qt_mat') as qt_mat
from {fato} f
join dw.dim_tempo t on t.sk_tempo = f.sk_tempo
join dw.dim_curso c on c.sk_curso = f.sk_curso
join dw.dim_indicador i on i.sk_indicador = f.sk_indicador
where i.codigo in ('qt_ing', 'qt_mat')
group by t.ano, c.ds_modalidade_ensino
order by t.ano, c.ds_modalidade_ensino;

-- name: Q02
-- titulo: Matrículas por 100 mil habitantes e posição de cada UF no ano (P2)
with uf as (
    select t.ano, l.co_uf, l.sg_uf, sum(f.quantidade) as qt_mat
    from {fato} f
    join dw.dim_tempo t on t.sk_tempo = f.sk_tempo
    join dw.dim_local l on l.sk_local = f.sk_local
    join dw.dim_indicador i on i.sk_indicador = f.sk_indicador
    where i.codigo = 'qt_mat' and l.co_uf is not null
    group by t.ano, l.co_uf, l.sg_uf)
select uf.ano, uf.sg_uf, uf.qt_mat, p.populacao,
       round(100000.0 * uf.qt_mat / p.populacao, 4) as tx_mat_100mil,
       rank() over (partition by uf.ano order by 100000.0 * uf.qt_mat / p.populacao desc) as posicao
from uf
join dw.ref_populacao_uf p on p.co_uf = uf.co_uf and p.ano = uf.ano
order by uf.ano, posicao, uf.sg_uf;

-- name: Q03
-- titulo: Desigualdade regional da taxa de matrículas por ano: razão máx./mín. e coeficiente de variação (P2)
with uf as (
    select t.ano, l.co_uf, sum(f.quantidade) as qt_mat
    from {fato} f
    join dw.dim_tempo t on t.sk_tempo = f.sk_tempo
    join dw.dim_local l on l.sk_local = f.sk_local
    join dw.dim_indicador i on i.sk_indicador = f.sk_indicador
    where i.codigo = 'qt_mat' and l.co_uf is not null
    group by t.ano, l.co_uf),
tx as (
    select uf.ano, 100000.0 * uf.qt_mat / p.populacao as tx
    from uf join dw.ref_populacao_uf p on p.co_uf = uf.co_uf and p.ano = uf.ano)
select ano, count(*) as n_ufs,
       round(max(tx), 4) as tx_max, round(min(tx), 4) as tx_min,
       round(max(tx) / min(tx), 4) as razao_max_min,
       round(stddev_samp(tx) / avg(tx), 4) as coef_variacao
from tx
group by ano
order by ano;

-- name: Q04
-- titulo: Peso da rede privada e dos programas FIES e PROUNI no ingresso (P3)
select t.ano,
       sum(f.quantidade) filter (where i.codigo = 'qt_ing') as qt_ing,
       sum(f.quantidade) filter (where i.codigo = 'qt_ing' and e.ds_rede = 'Privada') as qt_ing_privada,
       round(100.0 * sum(f.quantidade) filter (where i.codigo = 'qt_ing' and e.ds_rede = 'Privada')
             / nullif(sum(f.quantidade) filter (where i.codigo = 'qt_ing'), 0), 4) as pct_privada,
       sum(f.quantidade) filter (where i.codigo = 'qt_ing_fies') as qt_ing_fies,
       sum(f.quantidade) filter (where i.codigo in ('qt_ing_prounii', 'qt_ing_prounip')) as qt_ing_prouni
from {fato} f
join dw.dim_tempo t on t.sk_tempo = f.sk_tempo
join dw.dim_ies e on e.sk_ies = f.sk_ies
join dw.dim_indicador i on i.sk_indicador = f.sk_indicador
where i.codigo in ('qt_ing', 'qt_ing_fies', 'qt_ing_prounii', 'qt_ing_prounip')
group by t.ano
order by t.ano;

-- name: Q05
-- titulo: Perfil do ingressante por ano e modalidade: % feminino, % PPI e % com 25 anos ou mais (P4)
select t.ano, c.ds_modalidade_ensino,
       sum(f.quantidade) filter (where i.codigo = 'qt_ing') as qt_ing,
       round(100.0 * sum(f.quantidade) filter (where i.codigo = 'qt_ing_fem')
             / nullif(sum(f.quantidade) filter (where i.codigo = 'qt_ing'), 0), 4) as pct_fem,
       round(100.0 * sum(f.quantidade) filter (where i.codigo in ('qt_ing_preta', 'qt_ing_parda', 'qt_ing_indigena'))
             / nullif(sum(f.quantidade) filter (where i.codigo = 'qt_ing'), 0), 4) as pct_ppi,
       round(100.0 * sum(f.quantidade) filter (where i.codigo in ('qt_ing_25_29', 'qt_ing_30_34', 'qt_ing_35_39',
                                                                 'qt_ing_40_49', 'qt_ing_50_59', 'qt_ing_60_mais'))
             / nullif(sum(f.quantidade) filter (where i.codigo = 'qt_ing'), 0), 4) as pct_25_mais
from {fato} f
join dw.dim_tempo t on t.sk_tempo = f.sk_tempo
join dw.dim_curso c on c.sk_curso = f.sk_curso
join dw.dim_indicador i on i.sk_indicador = f.sk_indicador
where i.fluxo = 'Ingressantes'
group by t.ano, c.ds_modalidade_ensino
order by t.ano, c.ds_modalidade_ensino;

-- name: Q06
-- titulo: Desempenho no ENADE por rede e modalidade: nota média e ausência (P5)
select t.ano, e.ds_rede, f.ds_modalidade_enade,
       count(*) as n_inscritos,
       count(*) filter (where f.fl_nota_valida) as n_notas_validas,
       round(avg(f.nt_ger) filter (where f.fl_nota_valida), 4) as nt_ger_media,
       round(100.0 * count(*) filter (where not f.fl_presente) / count(*), 4) as pct_ausentes
from {fato_enade} f
join dw.dim_tempo t on t.sk_tempo = f.sk_tempo
join dw.dim_ies e on e.sk_ies = f.sk_ies
group by t.ano, e.ds_rede, f.ds_modalidade_enade
order by t.ano, e.ds_rede, f.ds_modalidade_enade;

-- name: Q07
-- titulo: As 10 áreas específicas (CINE) que mais ganharam matrículas entre o primeiro e o último ano
with m as (
    select t.ano, c.no_cine_area_especifica as area, sum(f.quantidade) as qt_mat
    from {fato} f
    join dw.dim_tempo t on t.sk_tempo = f.sk_tempo
    join dw.dim_curso c on c.sk_curso = f.sk_curso
    join dw.dim_indicador i on i.sk_indicador = f.sk_indicador
    where i.codigo = 'qt_mat'
    group by t.ano, c.no_cine_area_especifica),
lim as (select min(ano) as a0, max(ano) as a1 from m)
select m0.area, m0.qt_mat as qt_mat_inicio, m1.qt_mat as qt_mat_fim,
       m1.qt_mat - m0.qt_mat as variacao,
       round(100.0 * (m1.qt_mat - m0.qt_mat) / nullif(m0.qt_mat, 0), 4) as pct_variacao
from lim
join m m0 on m0.ano = lim.a0
join m m1 on m1.ano = lim.a1 and m1.area = m0.area
order by variacao desc, m0.area
limit 10;

-- name: Q08
-- titulo: Taxa de desvinculação (evasão) por ano, rede e modalidade
select t.ano, e.ds_rede, c.ds_modalidade_ensino,
       sum(f.quantidade) filter (where i.codigo = 'qt_sit_desvinculado') as qt_desvinculado,
       sum(f.quantidade) filter (where i.codigo = 'qt_mat') as qt_mat,
       round(100.0 * sum(f.quantidade) filter (where i.codigo = 'qt_sit_desvinculado')
             / nullif(sum(f.quantidade) filter (where i.codigo in ('qt_sit_desvinculado', 'qt_mat')), 0), 4)
             as tx_desvinculacao
from {fato} f
join dw.dim_tempo t on t.sk_tempo = f.sk_tempo
join dw.dim_ies e on e.sk_ies = f.sk_ies
join dw.dim_curso c on c.sk_curso = f.sk_curso
join dw.dim_indicador i on i.sk_indicador = f.sk_indicador
where i.codigo in ('qt_sit_desvinculado', 'qt_mat')
group by t.ano, e.ds_rede, c.ds_modalidade_ensino
order by t.ano, e.ds_rede, c.ds_modalidade_ensino;

-- name: Q09
-- titulo: Participação feminina nas matrículas por área geral (CINE) e ano
select t.ano, c.no_cine_area_geral,
       sum(f.quantidade) filter (where i.codigo = 'qt_mat_fem') as qt_mat_fem,
       sum(f.quantidade) filter (where i.codigo = 'qt_mat_masc') as qt_mat_masc,
       round(100.0 * sum(f.quantidade) filter (where i.codigo = 'qt_mat_fem')
             / nullif(sum(f.quantidade), 0), 4) as pct_fem
from {fato} f
join dw.dim_tempo t on t.sk_tempo = f.sk_tempo
join dw.dim_curso c on c.sk_curso = f.sk_curso
join dw.dim_indicador i on i.sk_indicador = f.sk_indicador
where i.codigo in ('qt_mat_fem', 'qt_mat_masc')
group by t.ano, c.no_cine_area_geral
order by t.ano, c.no_cine_area_geral;

-- name: Q10
-- titulo: Interiorização: % das matrículas fora das capitais, por região e ano
select t.ano, l.no_regiao,
       sum(f.quantidade) filter (where not l.in_capital) as qt_mat_interior,
       sum(f.quantidade) filter (where l.in_capital) as qt_mat_capital,
       round(100.0 * sum(f.quantidade) filter (where not l.in_capital) / nullif(sum(f.quantidade), 0), 4)
             as pct_interior
from {fato} f
join dw.dim_tempo t on t.sk_tempo = f.sk_tempo
join dw.dim_local l on l.sk_local = f.sk_local
join dw.dim_indicador i on i.sk_indicador = f.sk_indicador
where i.codigo = 'qt_mat' and l.tipo_local = 'Município'
group by t.ano, l.no_regiao
order by t.ano, l.no_regiao;
