-- Chaves, índices e visões materializadas — executado por supabase/carga.py depois do COPY.

-- ---------------------------------------------------------------- chaves da fato
alter table dw.fato_indicadores add primary key (id_oferta, sk_indicador);
alter table dw.fato_indicadores
    add constraint fk_fato_tempo     foreign key (sk_tempo)     references dw.dim_tempo (sk_tempo),
    add constraint fk_fato_local     foreign key (sk_local)     references dw.dim_local (sk_local),
    add constraint fk_fato_curso     foreign key (sk_curso)     references dw.dim_curso (sk_curso),
    add constraint fk_fato_ies       foreign key (sk_ies)       references dw.dim_ies (sk_ies),
    add constraint fk_fato_indicador foreign key (sk_indicador) references dw.dim_indicador (sk_indicador);
alter table dw.fato_enade
    add constraint fk_enade_tempo foreign key (sk_tempo) references dw.dim_tempo (sk_tempo),
    add constraint fk_enade_local foreign key (sk_local) references dw.dim_local (sk_local),
    add constraint fk_enade_curso foreign key (sk_curso) references dw.dim_curso (sk_curso),
    add constraint fk_enade_ies   foreign key (sk_ies)   references dw.dim_ies (sk_ies);

-- ---------------------------------------------------------------- índices
-- Todas as consultas filtram por indicador e agrupam por ano: (sk_indicador, sk_tempo) cobre o filtro
-- e serve de índice da FK sk_indicador. As demais FKs têm índice próprio para os joins com as dimensões.
create index ix_fato_indicador_tempo on dw.fato_indicadores (sk_indicador, sk_tempo);
create index ix_fato_local  on dw.fato_indicadores (sk_local);
create index ix_fato_curso  on dw.fato_indicadores (sk_curso);
create index ix_fato_ies    on dw.fato_indicadores (sk_ies);
create index ix_fato_tempo  on dw.fato_indicadores (sk_tempo);
create index ix_enade_tempo_ies on dw.fato_enade (sk_tempo, sk_ies);
create index ix_local_uf on dw.dim_local (sg_uf, no_regiao);
create index ix_curso_modalidade on dw.dim_curso (ds_modalidade_ensino);
-- painel: os três filtros (período, UF/região, modalidade) são aplicados nesta tabela
create index ix_painel_filtros on dw.agg_painel (ano, sg_uf, ds_modalidade_ensino);
create index ix_painel_regiao on dw.agg_painel (no_regiao, ano);

-- ---------------------------------------------------------------- visões materializadas
-- Equivalentes aos agregados da Gold, calculadas no próprio Postgres a partir da estrela (recorte).
create materialized view dw.mv_ingresso_matricula_ano as
select t.ano, c.ds_modalidade_ensino, e.ds_rede,
       sum(f.quantidade) filter (where i.codigo = 'qt_ing') as qt_ing,
       sum(f.quantidade) filter (where i.codigo = 'qt_mat') as qt_mat,
       sum(f.quantidade) filter (where i.codigo = 'qt_conc') as qt_conc
from dw.fato_indicadores f
join dw.dim_tempo t on t.sk_tempo = f.sk_tempo
join dw.dim_curso c on c.sk_curso = f.sk_curso
join dw.dim_ies e on e.sk_ies = f.sk_ies
join dw.dim_indicador i on i.sk_indicador = f.sk_indicador
where i.codigo in ('qt_ing', 'qt_mat', 'qt_conc')
group by t.ano, c.ds_modalidade_ensino, e.ds_rede;

create materialized view dw.mv_uf_ano as
select t.ano, l.sg_uf, l.no_regiao, sum(f.quantidade) as qt_mat, p.populacao,
       100000.0 * sum(f.quantidade) / p.populacao as tx_mat_100mil
from dw.fato_indicadores f
join dw.dim_tempo t on t.sk_tempo = f.sk_tempo
join dw.dim_local l on l.sk_local = f.sk_local
join dw.dim_indicador i on i.sk_indicador = f.sk_indicador
join dw.ref_populacao_uf p on p.co_uf = l.co_uf and p.ano = t.ano
where i.codigo = 'qt_mat'
group by t.ano, l.sg_uf, l.no_regiao, p.populacao;

create materialized view dw.mv_perfil_ingressantes as
select t.ano, c.ds_modalidade_ensino, i.tipo_perfil, i.categoria, sum(f.quantidade) as qt_ing
from dw.fato_indicadores f
join dw.dim_tempo t on t.sk_tempo = f.sk_tempo
join dw.dim_curso c on c.sk_curso = f.sk_curso
join dw.dim_indicador i on i.sk_indicador = f.sk_indicador
where i.fluxo = 'Ingressantes'
group by t.ano, c.ds_modalidade_ensino, i.tipo_perfil, i.categoria;

create index ix_mv_uf_ano on dw.mv_uf_ano (ano, sg_uf);
analyze;
