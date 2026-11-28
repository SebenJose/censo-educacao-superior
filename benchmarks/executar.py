"""Executa os testes de desempenho (E1–E12) segundo o protocolo de benchmarks/plano.md.

    python -m benchmarks.executar preparar          # cria os conjuntos de teste (uma vez)
    python -m benchmarks.executar E1 E2 E3          # experimentos escolhidos
    python -m benchmarks.executar todos             # todos (o cluster precisa estar de pé)
    python -m benchmarks.executar E9 --repeticoes 5

Protocolo: cada configuração roda 1 vez "fria" (aquecimento, registrada com fria=True) + N repetições;
cada execução dos experimentos Spark/pandas/DuckDB é um processo novo (caches limpos); tempo limite
de 30 min e teto de memória (BENCH_LIMITE_MEMORIA_MB, padrão 6 GB de RSS) por execução; falhas (memória,
tempo, cota) são registradas como resultado.
Saída: uma linha por execução em benchmarks/resultados.csv.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))
from benchmarks.registro import registrar  # noqa: E402
from benchmarks.tarefas import FRACOES  # noqa: E402

LIMITE_S = 30 * 60
# Teto de memória (RSS da árvore de processos) por execução. Sem ele, o pandas na base inteira esgota a RAM
# do computador e o OOM killer do sistema derruba contêineres do cluster no meio dos testes.
LIMITE_MEMORIA_MB = int(os.environ.get("BENCH_LIMITE_MEMORIA_MB", "6144"))


def _rss_arvore_mb(proc: "psutil.Process") -> float:
    import psutil
    try:
        procs = [proc, *proc.children(recursive=True)]
    except psutil.Error:
        return 0.0
    total = 0
    for p in procs:
        try:
            total += p.memory_info().rss
        except psutil.Error:
            pass
    return total / 2**20


def rodar_tarefa(tarefa: str, params: dict) -> dict:
    """Roda uma execução num processo novo e devolve as métricas (ou a falha)."""
    import psutil
    cmd = [sys.executable, "-m", "benchmarks.tarefas", tarefa, json.dumps(params)]
    with tempfile.TemporaryFile("w+") as out, tempfile.TemporaryFile("w+") as err:
        p = subprocess.Popen(cmd, stdout=out, stderr=err, text=True, cwd=RAIZ)
        proc, inicio, estouro = psutil.Process(p.pid), time.monotonic(), None
        while p.poll() is None:
            if time.monotonic() - inicio > LIMITE_S:
                estouro = "tempo"
            elif _rss_arvore_mb(proc) > LIMITE_MEMORIA_MB:
                estouro = "memoria"
            if estouro:
                for filho in proc.children(recursive=True):
                    filho.kill()
                p.kill()
                p.wait()
                break
            time.sleep(0.25)
        out.seek(0), err.seek(0)
        stdout, stderr = out.read(), err.read()
    if estouro == "tempo":
        return {"tempo_s": "falha_tempo_limite", "observacao": "passou de 30 min"}
    if estouro == "memoria":
        return {"tempo_s": "falha_memoria", "observacao": f"passou de {LIMITE_MEMORIA_MB} MB de RSS"}
    linha = next((l for l in stdout.splitlines() if l.startswith("@@RESULTADO@@")), None)
    if linha:
        return json.loads(linha.removeprefix("@@RESULTADO@@"))
    erro = (stderr or "")[-2000:]
    falha = "falha_memoria" if (p.returncode in (137, -9) or "MemoryError" in erro or "OutOfMemory" in erro
                                or "Cannot allocate" in erro) else "falha"
    return {"tempo_s": falha, "observacao": erro.strip().splitlines()[-1][:300] if erro.strip() else f"código {p.returncode}"}


def protocolo(experimento: str, tarefa: str, params: dict, repeticoes: int, **fixos) -> None:
    """1 execução fria + N repetições, uma linha por execução."""
    for rep in range(0, repeticoes + 1):
        r = rodar_tarefa(tarefa, params)
        obs = "; ".join(x for x in (r.pop("observacao", ""), r.pop("observacao_metricas", ""), fixos.pop("observacao", ""))
                        if x)
        registrar(experimento=experimento, repeticao=rep, fria=rep == 0, observacao=obs, **fixos,
                  **{k: v for k, v in r.items() if k in ("tempo_s", "memoria_mb", "cpu_pct", "shuffle_mb", "tarefas",
                                                         "linhas_resultado", "tamanho_mb")})
        print(f"  {experimento} {fixos.get('tecnologia', '')} {fixos.get('formato', '')} "
              f"f={fixos.get('fracao_dados', '')} ex={fixos.get('executores', '')} rep={rep}: {r.get('tempo_s')}")
        if isinstance(r.get("tempo_s"), str):  # falhou: não adianta repetir a mesma configuração
            break


def contagem(f: float):
    arq = RAIZ / "data" / "bench" / "_contagens.json"
    return json.loads(arq.read_text()).get(str(f), "") if arq.exists() else ""


# ======================================================================= experimentos Spark/local
def E1(n):
    """Tempo por tecnologia × tamanho dos dados."""
    for f in FRACOES:
        for tec in ("pandas", "duckdb", "pyspark_local", "pyspark_cluster"):
            ex = 4 if tec == "pyspark_cluster" else 1
            protocolo("E1", "agregacao", {"tecnologia": tec, "fracao": f, "executores": ex}, n,
                      tecnologia=tec, formato="parquet", fracao_dados=f, executores=ex, linhas_entrada=contagem(f))


def E2(n):
    """Speedup em função do número de executores (YARN)."""
    for ex in (1, 2, 4):
        protocolo("E2", "agregacao", {"tecnologia": "pyspark_cluster", "fracao": 1.0, "executores": ex}, n,
                  tecnologia="pyspark_cluster", formato="parquet", fracao_dados=1.0, executores=ex,
                  linhas_entrada=contagem(1.0))


def E3(n):
    """Leitura da Bronze: schema explícito (texto e tipado) × inferência."""
    for modo in ("explicito_texto", "explicito_tipado", "inferencia"):
        protocolo("E3", "leitura_bronze", {"modo": modo, "executores": 4}, n,
                  tecnologia="pyspark_cluster", formato=f"csv_{modo}", fracao_dados=1.0, executores=4)


def E4(n):
    """CSV (Bronze) × Parquet (Silver): tempo de consulta e tamanho em disco."""
    for fmt in ("csv", "parquet"):
        protocolo("E4", "formato", {"formato": fmt, "executores": 4}, n,
                  tecnologia="pyspark_cluster", formato=fmt, fracao_dados=1.0, executores=4)


def E5(n):
    """Partition pruning: filtro por ano com e sem particionamento."""
    for part in (True, False):
        protocolo("E5", "particao", {"particionado": part, "executores": 4}, n, tecnologia="pyspark_cluster",
                  formato="parquet_particionado" if part else "parquet_sem_particao", fracao_dados=1.0, executores=4)


def E6(n):
    """Broadcast join × sort-merge join com a tabela de população."""
    for b in (True, False):
        protocolo("E6", "join", {"broadcast": b, "executores": 4}, n, tecnologia="pyspark_cluster",
                  formato="broadcast_join" if b else "sort_merge_join", fracao_dados=1.0, executores=4)


def E7(n):
    """A mesma pergunta respondida na Silver × Gold (estrela) × Gold (agregado)."""
    for camada in ("silver", "gold_estrela", "gold_agregado"):
        protocolo("E7", "camada", {"camada": camada, "executores": 4}, n, tecnologia="pyspark_cluster",
                  formato=camada, fracao_dados=1.0, executores=4, consulta="Q01")


def E8(n):
    """Cache da fato em memória × sem cache (3 consultas seguidas)."""
    for c in (False, True):
        protocolo("E8", "cache", {"cache": c, "executores": 4}, n, tecnologia="pyspark_cluster",
                  formato="com_cache" if c else "sem_cache", fracao_dados=1.0, executores=4, consulta="Q01+Q04+Q05")


# ======================================================================= experimentos nos bancos em nuvem
def _bancos():
    from mongodb import pipelines as MP
    from supabase import consultas as SC
    return SC, MP


def E9(n):
    """As 10 consultas: Spark SQL (recorte) × Supabase × MongoDB Atlas — tempo no cliente."""
    from spark import comum as K
    from spark.gold import registrar_catalogo
    from warehouse.consultas import carregar, executar_spark
    SC, MP = _bancos()
    spark = K.sessao("bench-E9")
    registrar_catalogo(spark)
    conn, db = SC.conectar(leitura=True), MP.conectar(leitura=True)
    for nome in carregar():
        for rep in range(n + 1):
            for tec, fn in (("pyspark_cluster", lambda: executar_spark(spark, nome, "recorte")),
                            ("supabase", lambda: SC.executar(conn, nome)),
                            ("mongodb_atlas", lambda: MP.executar(db, nome))):
                try:
                    df, dt = fn()
                    registrar(experimento="E9", tecnologia=tec, formato={"pyspark_cluster": "parquet",
                              "supabase": "postgres", "mongodb_atlas": "documento"}[tec], fracao_dados="recorte",
                              executores=4 if tec == "pyspark_cluster" else "-", repeticao=rep, fria=rep == 0,
                              consulta=nome, tempo_s=round(dt, 4), linhas_resultado=len(df))
                except Exception as e:  # noqa: BLE001
                    registrar(experimento="E9", tecnologia=tec, repeticao=rep, consulta=nome, tempo_s="falha",
                              observacao=f"{type(e).__name__}: {str(e)[:200]}")
        print(f"  E9 {nome} ok")
    conn.close()


def E10(n):
    """Latência de rede: SELECT 1 (Postgres) e ping (MongoDB)."""
    SC, MP = _bancos()
    conn, db = SC.conectar(leitura=True), MP.conectar(leitura=True)
    for rep in range(n + 1):
        ms_pg = SC.latencia(conn)
        t0 = time.perf_counter()
        db.command("ping")
        ms_mg = 1000 * (time.perf_counter() - t0)
        for tec, ms in (("supabase", ms_pg), ("mongodb_atlas", ms_mg)):
            registrar(experimento="E10", tecnologia=tec, formato="rede", fracao_dados="-", executores="-",
                      repeticao=rep, fria=rep == 0, consulta="SELECT 1" if tec == "supabase" else "ping",
                      tempo_s=round(ms / 1000, 5), latencia_rede_ms=round(ms, 2),
                      observacao=f"região: {os.environ.get('SUPABASE_REGIAO' if tec == 'supabase' else 'MONGODB_REGIAO', '?')}")
    print("  E10 ok")
    conn.close()


def E11(n):
    """Tempo de processamento no servidor: EXPLAIN ANALYZE × explain('executionStats')."""
    from warehouse.consultas import carregar
    SC, MP = _bancos()
    conn, db = SC.conectar(leitura=True), MP.conectar(leitura=True)
    for nome in carregar():
        for rep in range(n + 1):
            _, ms_pg = SC.explicar(conn, nome)
            registrar(experimento="E11", tecnologia="supabase", formato="postgres", fracao_dados="recorte",
                      executores="-", repeticao=rep, fria=rep == 0, consulta=nome, tempo_s=round(ms_pg / 1000, 5),
                      tempo_servidor_ms=ms_pg)
            try:
                _, ms_mg = MP.explicar(db, nome)
                registrar(experimento="E11", tecnologia="mongodb_atlas", formato="documento", fracao_dados="recorte",
                          executores="-", repeticao=rep, fria=rep == 0, consulta=nome,
                          tempo_s=round((ms_mg or 0) / 1000, 5), tempo_servidor_ms=ms_mg)
            except Exception as e:  # noqa: BLE001
                registrar(experimento="E11", tecnologia="mongodb_atlas", repeticao=rep, consulta=nome,
                          tempo_s="falha", observacao=f"{type(e).__name__}: {str(e)[:200]}")
        print(f"  E11 {nome} ok")
    conn.close()


def E12(n):
    """Tempo de carga nos dois bancos (as cargas registram a própria linha em resultados.csv)."""
    from mongodb import carga as MC
    from supabase import carga as PC
    for _ in range(n + 1):
        try:
            PC.main()
        except Exception as e:  # noqa: BLE001 — cota excedida etc.: também é resultado
            registrar(experimento="E12", tecnologia="supabase", tempo_s="falha", observacao=str(e)[:300])
        try:
            MC.main()
        except Exception as e:  # noqa: BLE001
            registrar(experimento="E12", tecnologia="mongodb_atlas", tempo_s="falha", observacao=str(e)[:300])


EXPERIMENTOS = {f"E{i}": globals()[f"E{i}"] for i in range(1, 13)}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("experimentos", nargs="+", help="E1 … E12, 'todos' ou 'preparar'")
    ap.add_argument("--repeticoes", type=int, default=5)
    a = ap.parse_args(argv)
    if a.experimentos == ["preparar"]:
        print(rodar_tarefa("preparar", {}))
        return 0
    lista = list(EXPERIMENTOS) if a.experimentos == ["todos"] else a.experimentos
    for e in lista:
        print(f"[{e}] {EXPERIMENTOS[e].__doc__.strip().splitlines()[0]}")
        EXPERIMENTOS[e](a.repeticoes)
    return 0


if __name__ == "__main__":
    sys.exit(main())
