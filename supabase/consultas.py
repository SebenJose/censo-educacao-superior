"""Executa as 10 consultas no Supabase, grava os resultados e o EXPLAIN ANALYZE de três delas.

    python -m supabase.consultas

Saídas: reports/consultas/<Qxx>_supabase.csv e reports/explain/<Qxx>_postgres.txt
"""
from __future__ import annotations

import os
import sys
import time
from pathlib import Path

import pandas as pd
import psycopg

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))
from supabase.carga import carregar_env  # noqa: E402
from warehouse.consultas import carregar, renderizar  # noqa: E402

EXPLICAR = ["Q01", "Q02", "Q06"]


def conectar(leitura: bool = False):
    carregar_env()
    url = os.environ.get("SUPABASE_DB_URL_LEITURA" if leitura else "SUPABASE_DB_URL") or os.environ["SUPABASE_DB_URL"]
    # prepare_threshold=None: o pooler do Supabase em modo transação (porta 6543, usado pelo usuário somente
    # leitura) não mantém prepared statements entre transações; sem isso, a 6ª execução da mesma consulta
    # falha com DuplicatePreparedStatement.
    return psycopg.connect(url, autocommit=True, prepare_threshold=None)


def executar(conn, nome: str) -> tuple[pd.DataFrame, float]:
    q = renderizar(carregar()[nome]["sql"], "supabase")
    t0 = time.perf_counter()
    with conn.cursor() as cur:
        cur.execute(q)
        cols = [d.name for d in cur.description]
        df = pd.DataFrame(cur.fetchall(), columns=cols)
    return df, time.perf_counter() - t0


def explicar(conn, nome: str) -> tuple[str, float]:
    """EXPLAIN (ANALYZE, BUFFERS): plano real e tempo de execução no servidor (ms)."""
    q = renderizar(carregar()[nome]["sql"], "supabase")
    with conn.cursor() as cur:
        cur.execute("explain (analyze, buffers, format text) " + q)
        texto = "\n".join(r[0] for r in cur.fetchall())
    ms = float(next(l for l in texto.splitlines() if "Execution Time" in l).split(":")[1].split()[0])
    return texto, ms


def latencia(conn) -> float:
    with conn.cursor() as cur:
        t0 = time.perf_counter()
        cur.execute("select 1")
        cur.fetchone()
    return 1000 * (time.perf_counter() - t0)


def main() -> int:
    (RAIZ / "reports" / "consultas").mkdir(parents=True, exist_ok=True)
    (RAIZ / "reports" / "explain").mkdir(parents=True, exist_ok=True)
    with conectar() as conn:
        print(f"latência (SELECT 1): {latencia(conn):.1f} ms")
        for nome, q in carregar().items():
            df, dt = executar(conn, nome)
            df.to_csv(RAIZ / "reports" / "consultas" / f"{nome}_supabase.csv", index=False)
            print(f"{nome}: {len(df)} linhas em {dt * 1000:.0f} ms — {q['titulo']}")
        for nome in EXPLICAR:
            texto, ms = explicar(conn, nome)
            (RAIZ / "reports" / "explain" / f"{nome}_postgres.txt").write_text(texto, encoding="utf-8")
            print(f"EXPLAIN ANALYZE {nome}: {ms:.1f} ms no servidor")
    return 0


if __name__ == "__main__":
    sys.exit(main())
