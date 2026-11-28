"""Carga do data warehouse no Supabase (PostgreSQL) a partir de data/servico/*.parquet.

Ordem: DDL (schema.sql) → dimensões → fatos (recorte) → agregados → chaves, índices e visões
materializadas (indices.sql) → usuário somente leitura (permissoes.sql) → medição de tamanho.
A carga usa COPY ... FROM STDIN (psycopg 3), o caminho mais rápido para o Postgres.

Variáveis (arquivo .env na raiz, nunca versionado):
    SUPABASE_DB_URL       string de conexão com permissão de escrita (pooler em modo sessão, porta 5432)
    PAINEL_DB_PASSWORD    senha do usuário somente leitura `painel_leitura`

Uso:  python -m supabase.carga
"""
from __future__ import annotations

import io
import os
import sys
import time
from pathlib import Path

import pandas as pd
import psycopg
from psycopg import sql

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))
from benchmarks.registro import registrar  # noqa: E402

SERVICO = RAIZ / "data" / "servico"
ORDEM = ["dim_tempo", "dim_local", "dim_curso", "dim_ies", "dim_indicador", "ref_populacao_uf",
         "fato_indicadores", "fato_enade",
         "agg_painel", "agg_brasil_ano", "agg_uf_ano", "agg_perfil_ingressantes", "agg_area_ano",
         "agg_enade_resumo", "agg_enade_curso"]
LOTE = 200_000


def carregar_env() -> None:
    try:
        from dotenv import load_dotenv
        load_dotenv(RAIZ / ".env")
    except ImportError:
        pass


def colunas(cur, tabela: str) -> list[str]:
    cur.execute("select column_name from information_schema.columns where table_schema = 'dw' "
                "and table_name = %s order by ordinal_position", (tabela,))
    return [r[0] for r in cur.fetchall()]


def copiar(conn, tabela: str) -> tuple[int, float]:
    df = pd.read_parquet(SERVICO / f"{tabela}.parquet", dtype_backend="numpy_nullable")
    with conn.cursor() as cur:
        cols = colunas(cur, tabela)
        faltando = set(cols) - set(df.columns)
        if faltando:
            raise ValueError(f"{tabela}: colunas ausentes no parquet: {faltando}")
        df = df[cols]
        t0 = time.perf_counter()
        comando = sql.SQL("copy dw.{} ({}) from stdin with (format csv, null '\\N')").format(
            sql.Identifier(tabela), sql.SQL(", ").join(map(sql.Identifier, cols)))
        with cur.copy(comando) as cp:
            for i in range(0, len(df), LOTE):
                buf = io.StringIO()
                df.iloc[i:i + LOTE].to_csv(buf, index=False, header=False, na_rep="\\N")
                cp.write(buf.getvalue())
    return len(df), time.perf_counter() - t0


def tamanhos(conn) -> pd.DataFrame:
    with conn.cursor() as cur:
        cur.execute("""select c.relname, c.relkind, pg_total_relation_size(c.oid), pg_relation_size(c.oid),
                              pg_indexes_size(c.oid), c.reltuples::bigint
                       from pg_class c join pg_namespace n on n.oid = c.relnamespace
                       where n.nspname = 'dw' and c.relkind in ('r', 'm') order by 3 desc""")
        df = pd.DataFrame(cur.fetchall(), columns=["objeto", "tipo", "bytes_total", "bytes_tabela",
                                                   "bytes_indices", "linhas_estimadas"])
        cur.execute("select pg_database_size(current_database())")
        banco = cur.fetchone()[0]
    df["tipo"] = df["tipo"].map({"r": "tabela", "m": "visão materializada"})
    df = pd.concat([df, pd.DataFrame([{"objeto": "(banco inteiro: pg_database_size)", "tipo": "banco",
                                       "bytes_total": banco}])], ignore_index=True)
    df.insert(0, "servico", "supabase")
    return df


def main() -> int:
    carregar_env()
    url = os.environ.get("SUPABASE_DB_URL")
    if not url:
        print("Defina SUPABASE_DB_URL no .env (ver .env.example)")
        return 1
    tempos, linhas = {}, {}
    t_total = time.perf_counter()
    with psycopg.connect(url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute((RAIZ / "supabase" / "schema.sql").read_text(encoding="utf-8"))
        for t in ORDEM:
            n, dt = copiar(conn, t)
            linhas[t], tempos[t] = n, dt
            print(f"  {t}: {n:,} linhas em {dt:.1f}s")
        t0 = time.perf_counter()
        with conn.cursor() as cur:
            cur.execute((RAIZ / "supabase" / "indices.sql").read_text(encoding="utf-8"))
        tempos["indices_e_visoes"] = time.perf_counter() - t0
        print(f"  chaves, índices e visões materializadas: {tempos['indices_e_visoes']:.1f}s")
        with conn.cursor() as cur:
            senha = os.environ.get("PAINEL_DB_PASSWORD")
            if senha:
                cur.execute("select 1 from pg_roles where rolname = 'painel_leitura'")
                verbo = "alter" if cur.fetchone() else "create"
                cur.execute(sql.SQL(verbo + " role painel_leitura with login password {}").format(sql.Literal(senha)))
                cur.execute((RAIZ / "supabase" / "permissoes.sql").read_text(encoding="utf-8"))
                print("  usuário painel_leitura: somente SELECT no esquema dw")
            else:
                print("  [aviso] PAINEL_DB_PASSWORD não definido: usuário somente leitura não criado")
        tam = tamanhos(conn)
    total = time.perf_counter() - t_total
    arq = RAIZ / "reports" / "servico_tamanhos.csv"
    antigo = pd.read_csv(arq) if arq.exists() else pd.DataFrame()
    if len(antigo):
        antigo = antigo[antigo["servico"] != "supabase"]
    pd.concat([antigo, tam], ignore_index=True).to_csv(arq, index=False)
    mb = tam.loc[tam.tipo == "banco", "bytes_total"].iloc[0] / 2**20
    print(f"\nSupabase: {sum(linhas.values()):,} linhas em {total:.1f}s; banco ocupa {mb:,.1f} MB")
    registrar(experimento="E12", tecnologia="supabase", formato="postgres", fracao_dados="recorte",
              executores="-", repeticao=1, tempo_s=round(total, 3), linhas_entrada=sum(linhas.values()),
              tamanho_mb=round(mb, 1), observacao="carga completa via COPY (dimensões, recorte, agregados, índices)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
