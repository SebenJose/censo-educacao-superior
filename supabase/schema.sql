-- =====================================================================================
-- Data warehouse no Supabase (PostgreSQL): esquema estrela no esquema dw.
-- Executado por supabase/carga.py (DROP + CREATE: a carga é sempre completa e idempotente).
-- Índices e chaves estrangeiras são criados DEPOIS da carga (supabase/indices.sql), o que deixa
-- o COPY bem mais rápido.
-- =====================================================================================
drop schema if exists dw cascade;
create schema dw;
comment on schema dw is 'Data warehouse do Censo da Educação Superior (INEP) — Parte 2 do projeto';

-- ---------------------------------------------------------------- dimensões
create table dw.dim_tempo (
    sk_tempo              smallint primary key,
    ano                   smallint not null unique,
    quadrienio            text not null,
    fl_pandemia           boolean not null,
    fl_censo_demografico  boolean not null,
    fl_ano_enade          boolean not null,
    dt_inicio_ano         date not null
);

create table dw.dim_local (
    sk_local           integer primary key,
    tipo_local         text not null,          -- Município | UF sem município | EAD – nível Brasil | Exterior | Não informado
    co_municipio       integer,
    no_municipio       text,
    in_capital         boolean not null,
    co_uf              smallint,
    sg_uf              char(2) not null,
    no_uf              text not null,
    no_regiao          text not null,
    fl_municipio_ibge  boolean not null
);

create table dw.dim_curso (
    sk_curso                  integer primary key,   -- -1 = não casou com o Censo (ENADE)
    co_curso                  integer,
    no_curso                  text,
    co_cine_rotulo            text,
    no_cine_rotulo            text,
    co_cine_area_geral        text,
    no_cine_area_geral        text,
    co_cine_area_especifica   text,
    no_cine_area_especifica   text,
    tp_grau_academico         smallint,
    ds_grau_academico         text,
    tp_modalidade_ensino      smallint,
    ds_modalidade_ensino      text,
    in_gratuito               smallint,
    ano_inicio                smallint,
    ano_fim                   smallint
);

create table dw.dim_ies (
    sk_ies                       integer primary key,  -- -1 = não casou com o Censo (ENADE)
    co_ies                       integer,
    tp_categoria_administrativa  smallint,
    ds_categoria_administrativa  text,
    tp_rede                      smallint,
    ds_rede                      text,
    tp_organizacao_academica     smallint,
    ds_organizacao_academica     text,
    ano_inicio                   smallint,
    ano_fim                      smallint
);

create table dw.dim_indicador (
    sk_indicador         smallint primary key,
    codigo               text not null unique,
    fluxo                text not null,
    tipo_perfil          text not null,
    categoria            text not null,
    natureza             text not null,      -- estoque (semiaditiva no tempo) | fluxo (aditiva)
    fl_perfil_exaustivo  boolean not null,   -- categorias do perfil somam o total?
    descricao            text not null
);

create table dw.ref_populacao_uf (
    ano        smallint not null,
    co_uf      smallint not null,
    sg_uf      char(2) not null,
    no_regiao  text not null,
    populacao  integer not null,
    origem     text not null,
    primary key (ano, co_uf)
);

-- ---------------------------------------------------------------- fatos (recorte)
create table dw.fato_indicadores (
    id_oferta     bigint   not null,   -- dimensão degenerada: oferta de curso × ano
    sk_tempo      smallint not null,
    sk_local      integer  not null,
    sk_curso      integer  not null,
    sk_ies        integer  not null,
    sk_indicador  smallint not null,
    quantidade    integer  not null,
    ano           smallint not null
);

create table dw.fato_enade (
    sk_tempo             smallint not null,
    sk_local             integer  not null,
    sk_curso             integer  not null,
    sk_ies               integer  not null,
    co_curso             integer,
    co_grupo             integer,
    ds_modalidade_enade  text,
    ds_presenca          text,
    fl_presente          boolean,
    fl_nota_valida       boolean,
    nt_ger               numeric(6, 3),
    nt_fg                numeric(6, 3),
    nt_ce                numeric(6, 3),
    ano                  smallint not null
);

-- ---------------------------------------------------------------- agregados completos (da Gold)
create table dw.agg_painel (
    ano smallint, sg_uf char(2), no_uf text, no_regiao text, ds_modalidade_ensino text, ds_rede text,
    qt_ing bigint, qt_mat bigint, qt_conc bigint, qt_desvinculado bigint, qt_ing_fem bigint,
    qt_mat_fem bigint, qt_ing_ppi bigint, qt_ing_25_mais bigint, populacao bigint
);
create table dw.agg_brasil_ano (
    ano smallint, ds_modalidade_ensino text, ds_rede text, n_cursos bigint, qt_vagas bigint,
    qt_inscritos bigint, qt_ing bigint, qt_mat bigint, qt_conc bigint, qt_desvinculado bigint, qt_trancada bigint
);
create table dw.agg_uf_ano (
    ano smallint, co_uf smallint, sg_uf char(2), no_regiao text, populacao bigint, origem_populacao text,
    qt_ing bigint, qt_mat bigint, qt_conc bigint, qt_mat_presencial bigint, qt_mat_ead bigint, qt_mat_publica bigint,
    tx_mat_100mil double precision, tx_ing_100mil double precision, tx_mat_presencial_100mil double precision,
    tx_mat_publica_100mil double precision, pct_mat_ead double precision, rank_tx_mat integer,
    tx_mat_100mil_mm3 double precision
);
create table dw.agg_perfil_ingressantes (
    ano smallint, ds_rede text, ds_modalidade_ensino text, qt_ing bigint, qt_ing_fem bigint, qt_ing_ppi bigint,
    qt_ing_branca bigint, qt_ing_cor_nd bigint, qt_ing_25_mais bigint, qt_ing_18_24 bigint, qt_ing_noturno bigint,
    qt_ing_fies bigint, qt_ing_prouni bigint, qt_ing_reserva_vaga bigint, qt_ing_escola_publica bigint,
    qt_ing_escola_privada bigint, qt_mat bigint, qt_mat_fies bigint, qt_mat_prouni bigint
);
create table dw.agg_area_ano (
    ano smallint, no_cine_area_geral text, ds_modalidade_ensino text, qt_ing bigint, qt_mat bigint, qt_conc bigint
);
create table dw.agg_enade_resumo (
    ano smallint, ds_rede text, ds_modalidade_enade text, no_cine_area_geral text, n_inscritos bigint,
    n_notas_validas bigint, nt_ger_media double precision, nt_ger_dp double precision,
    nt_ger_p10 double precision, nt_ger_p25 double precision, nt_ger_p50 double precision,
    nt_ger_p75 double precision, nt_ger_p90 double precision
);
create table dw.agg_enade_curso (
    ano smallint, co_curso integer, n_inscritos bigint, n_notas_validas bigint, tx_ausencia double precision,
    nt_ger_media double precision, nt_fg_media double precision, nt_ce_media double precision, co_ies integer,
    co_grupo integer, ds_rede text, ds_modalidade_enade text, no_cine_area_geral text, co_uf_curso smallint,
    no_regiao text, pct_fem double precision, idade_media double precision, idade_mediana double precision,
    qt_mat_censo bigint, qt_ing_censo bigint
);
