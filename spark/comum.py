"""Peças compartilhadas da Parte 2: caminhos do data lake, sessão Spark e acesso ao sistema de arquivos.

O mesmo código roda em dois lugares:
  * no cluster Docker:  DATALAKE=hdfs://namenode:8020/datalake  e  SPARK_MASTER=yarn
  * fora do cluster (testes, notebook local):  DATALAKE=file:///caminho/absoluto  e  SPARK_MASTER=local[*]
"""
from __future__ import annotations

import os
import shutil
import socket
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ / "src"))
import config as C  # noqa: E402  (configuração da Parte 1: anos, URLs, UFs)

DATALAKE = os.environ.get("DATALAKE", f"file://{RAIZ / 'data' / 'datalake'}").rstrip("/")
BRONZE = f"{DATALAKE}/bronze"
SILVER = f"{DATALAKE}/silver"
GOLD = f"{DATALAKE}/gold"
BENCH = f"{DATALAKE}/bench"
REPORTS = RAIZ / "reports"
SERVICO_LOCAL = RAIZ / "data" / "servico"     # exportação da Gold (recorte) para Supabase/MongoDB
REPORTS.mkdir(exist_ok=True)

# Fontes e codificação de origem dos arquivos brutos (o INEP publica em latin-1)
ENCODING_ORIGEM = "ISO-8859-1"


# ======================================================================= sessão Spark
def sessao(app: str = "censo-parte2", executores: int | None = None, extra: dict | None = None):
    """Cria (ou reaproveita) a SparkSession.

    `executores` fixa spark.executor.instances (usado no teste de speedup); com YARN cada
    executor tem 1 núcleo e 1 GB (docker/spark/spark-defaults.conf).
    """
    from pyspark.sql import SparkSession

    master = os.environ.get("SPARK_MASTER", "local[*]")
    b = SparkSession.builder.appName(app).master(master)
    if master.startswith("yarn"):
        b = b.config("spark.driver.host", socket.gethostname())
        if executores:
            b = b.config("spark.executor.instances", str(executores)) \
                 .config("spark.dynamicAllocation.enabled", "false")
        b = b.enableHiveSupport()
    else:
        b = (b.config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "4g"))
              .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "16"))
              .config("spark.sql.adaptive.enabled", "true")
              .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
              .config("spark.ui.showConsoleProgress", "false"))
    for k, v in (extra or {}).items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def info_cluster(spark) -> dict:
    """Configuração efetiva (para o relatório e para cada linha de benchmark)."""
    sc = spark.sparkContext
    conf = dict(sc.getConf().getAll())
    return {
        "master": sc.master,
        "versao_spark": spark.version,
        "versao_java": spark._jvm.System.getProperty("java.version"),
        "versao_hadoop": spark._jvm.org.apache.hadoop.util.VersionInfo.getVersion(),
        "executores": conf.get("spark.executor.instances", "local"),
        "cores_por_executor": conf.get("spark.executor.cores", "-"),
        "memoria_executor": conf.get("spark.executor.memory", "-"),
        "memoria_driver": conf.get("spark.driver.memory", "-"),
        "paralelismo_padrao": sc.defaultParallelism,
        "shuffle_partitions": conf.get("spark.sql.shuffle.partitions", "200"),
    }


# ======================================================================= sistema de arquivos
def eh_hdfs(caminho: str) -> bool:
    return caminho.startswith("hdfs://")


def local(caminho: str) -> Path:
    """file:///x/y -> Path('/x/y')."""
    return Path(caminho.removeprefix("file://"))


def hdfs(*args: str, entrada=None, capturar=True) -> subprocess.CompletedProcess:
    return subprocess.run(["hdfs", "dfs", *args], input=entrada, capture_output=capturar,
                          check=True, text=entrada is None or isinstance(entrada, str))


def mkdirs(caminho: str) -> None:
    if eh_hdfs(caminho):
        hdfs("-mkdir", "-p", caminho)
    else:
        local(caminho).mkdir(parents=True, exist_ok=True)


def existe(caminho: str) -> bool:
    if eh_hdfs(caminho):
        return subprocess.run(["hdfs", "dfs", "-test", "-e", caminho]).returncode == 0
    return local(caminho).exists()


def tamanho(caminho: str) -> int:
    """Bytes ocupados (sem contar réplicas)."""
    if eh_hdfs(caminho):
        saida = hdfs("-du", "-s", caminho).stdout.split()
        return int(saida[0])
    p = local(caminho)
    if p.is_file():
        return p.stat().st_size
    return sum(f.stat().st_size for f in p.rglob("*") if f.is_file())


def gravar_stream(origem_binaria, destino: str, bloco: int = 1 << 20) -> int:
    """Copia um arquivo aberto em modo binário para `destino` sem alterar nenhum byte."""
    mkdirs(destino.rsplit("/", 1)[0])
    total = 0
    if eh_hdfs(destino):
        proc = subprocess.Popen(["hdfs", "dfs", "-put", "-f", "-", destino], stdin=subprocess.PIPE)
        for b in iter(lambda: origem_binaria.read(bloco), b""):
            proc.stdin.write(b)
            total += len(b)
        proc.stdin.close()
        if proc.wait() != 0:
            raise RuntimeError(f"falha ao gravar {destino} no HDFS")
    else:
        with open(local(destino), "wb") as f:
            for b in iter(lambda: origem_binaria.read(bloco), b""):
                f.write(b)
                total += len(b)
    return total


def gravar_texto(texto: str, destino: str) -> None:
    mkdirs(destino.rsplit("/", 1)[0])
    if eh_hdfs(destino):
        subprocess.run(["hdfs", "dfs", "-put", "-f", "-", destino], input=texto.encode("utf-8"), check=True)
    else:
        local(destino).write_text(texto, encoding="utf-8")


def remover(caminho: str) -> None:
    if eh_hdfs(caminho):
        subprocess.run(["hdfs", "dfs", "-rm", "-r", "-f", "-skipTrash", caminho], capture_output=True)
    elif local(caminho).exists():
        p = local(caminho)
        shutil.rmtree(p) if p.is_dir() else p.unlink()


# ======================================================================= utilidades
@contextmanager
def cronometro(rotulo: str, registro: dict | None = None):
    t0 = time.perf_counter()
    yield
    dt = time.perf_counter() - t0
    print(f"  ⏱ {rotulo}: {dt:,.1f} s")
    if registro is not None:
        registro[rotulo] = round(dt, 3)


def contar_por_particao(spark, caminho: str, coluna: str = "ano"):
    return spark.read.parquet(caminho).groupBy(coluna).count().orderBy(coluna).toPandas()
