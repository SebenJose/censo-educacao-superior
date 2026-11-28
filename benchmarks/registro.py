"""Gravação padronizada de resultados em benchmarks/resultados.csv (uma linha por execução)."""
from __future__ import annotations

import csv
import os
import platform
from datetime import datetime, timezone
from pathlib import Path

ARQUIVO = Path(__file__).resolve().parent / "resultados.csv"
COLUNAS = ["experimento", "tecnologia", "formato", "fracao_dados", "executores", "repeticao", "tempo_s",
           "consulta", "memoria_mb", "cpu_pct", "shuffle_mb", "tarefas", "linhas_resultado", "linhas_entrada",
           "tamanho_mb", "latencia_rede_ms", "tempo_servidor_ms", "fria", "observacao", "hardware", "data"]


def hardware() -> str:
    try:
        import psutil
        mem = f"{psutil.virtual_memory().total / 2**30:.0f}GB"
    except Exception:  # pragma: no cover
        mem = "?"
    return f"{platform.node()}|{os.cpu_count()}cpu|{mem}|{platform.system()}"


def registrar(**campos) -> dict:
    linha = {c: campos.get(c, "") for c in COLUNAS}
    linha["hardware"] = linha["hardware"] or hardware()
    linha["data"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    novo = not ARQUIVO.exists()
    with open(ARQUIVO, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=COLUNAS)
        if novo:
            w.writeheader()
        w.writerow(linha)
    return linha
