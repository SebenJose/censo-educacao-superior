"""Confere se as 10 consultas devolvem os mesmos números no Spark SQL (recorte), no Supabase e no MongoDB.

Lê reports/consultas/<Qxx>_{spark_recorte,supabase,mongodb}.csv, alinha pelas colunas de agrupamento
e compara cada coluna numérica (tolerância de 0,001: o SQL arredonda percentuais a 4 casas).
Saída: reports/validacao_consultas.csv

Uso:  python -m warehouse.comparar
"""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))
from warehouse.consultas import CHAVES, carregar  # noqa: E402

PASTA = RAIZ / "reports" / "consultas"
FONTES = {"spark": "spark_recorte", "supabase": "supabase", "mongodb": "mongodb"}


def ler(nome: str, fonte: str) -> pd.DataFrame | None:
    arq = PASTA / f"{nome}_{FONTES[fonte]}.csv"
    return pd.read_csv(arq) if arq.exists() else None


def comparar(nome: str, a: pd.DataFrame, b: pd.DataFrame) -> dict:
    k = CHAVES[nome]
    for df in (a, b):
        for c in k:
            df[c] = df[c].astype(str).replace({"nan": "∅", "None": "∅", "<NA>": "∅"})
    m = a.merge(b, on=k, how="outer", suffixes=("_a", "_b"), indicator=True)
    so_um_lado = int((m["_merge"] != "both").sum())
    divergentes, colunas = 0, []
    for c in [c for c in a.columns if c not in k and c in b.columns]:
        x, y = pd.to_numeric(m[f"{c}_a"], errors="coerce"), pd.to_numeric(m[f"{c}_b"], errors="coerce")
        ok = np.isclose(x.fillna(-1e18), y.fillna(-1e18), rtol=1e-6, atol=1e-3)
        if (~ok).any():
            divergentes += int((~ok).sum())
            colunas.append(c)
    return {"linhas_a": len(a), "linhas_b": len(b), "linhas_so_em_um_lado": so_um_lado,
            "valores_divergentes": divergentes, "colunas_divergentes": ",".join(colunas),
            "ok": so_um_lado == 0 and divergentes == 0}


def main() -> int:
    linhas = []
    for nome in carregar():
        base = ler(nome, "spark")
        for outra in ("supabase", "mongodb"):
            df = ler(nome, outra)
            if base is None or df is None:
                continue
            linhas.append({"consulta": nome, "comparacao": f"spark × {outra}", **comparar(nome, base.copy(), df.copy())})
    out = pd.DataFrame(linhas)
    out.to_csv(RAIZ / "reports" / "validacao_consultas.csv", index=False)
    if len(out):
        print(out.to_string(index=False))
        print(f"\n{int(out.ok.sum())}/{len(out)} comparações idênticas")
    return 0 if len(out) and out.ok.all() else 1


if __name__ == "__main__":
    sys.exit(main())
