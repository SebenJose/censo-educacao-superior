"""Roda o pipeline DuckDB da Parte 1 sobre os ZIPs/JSONs já presentes em data/bronze/raw (sem rede).

Usado pelo teste ponta a ponta para ter a "verdade" da Parte 1 sobre os dados sintéticos.
Uso:  python -m tests.rodar_parte1
"""
from __future__ import annotations

import json
import sys
import zipfile
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import config as C  # noqa: E402
import coleta  # noqa: E402


def main() -> int:
    for ano in C.ANOS_CENSO:
        z = C.RAW_CENSO / Path(C.URL_CENSO.format(ano=ano)).name
        if not z.exists():
            continue
        with zipfile.ZipFile(z) as zf:
            for tabela, padrao in [("censo_cursos", "CURSOS"), ("censo_ies", "_IES_")]:
                membro = next(n for n in zf.namelist() if padrao in n.upper() and n.upper().endswith(".CSV"))
                csv = coleta.extrair(zf, membro, coleta.TMP / tabela / f"{ano}.csv")
                coleta.csv_para_parquet(csv, C.BRONZE / tabela, ano)
    for ano, url in C.URL_ENADE.items():
        z = C.RAW_ENADE / Path(url).name
        if not z.exists():
            continue
        with zipfile.ZipFile(z) as zf:
            for arq, tabela in C.ENADE_ARQUIVOS.items():
                membro = next(n for n in zf.namelist() if n.lower().endswith(f"_{arq}.txt"))
                csv = coleta.extrair(zf, membro, coleta.TMP / tabela / f"{ano}.csv")
                coleta.csv_para_parquet(csv, C.BRONZE / tabela, ano)
    partes = []
    for nome in ("sidra_6579_estimativas", "sidra_4709_censo2022", "sidra_1378_censo2010"):
        df = coleta._sidra_df(json.loads((C.RAW_IBGE / f"{nome}.json").read_text()))
        df["origem"] = nome
        partes.append(df)
    pop = pd.concat(partes).dropna(subset=["populacao"])
    (C.BRONZE / "ibge_populacao_uf").mkdir(parents=True, exist_ok=True)
    pop.to_parquet(C.BRONZE / "ibge_populacao_uf" / "populacao_uf.parquet", index=False)
    linhas = []
    for m in json.loads((C.RAW_IBGE / "municipios.json").read_text()):
        mic = m.get("microrregiao") or {}
        uf = (mic.get("mesorregiao") or {}).get("UF") or \
             ((m.get("regiao-imediata") or {}).get("regiao-intermediaria") or {}).get("UF") or {}
        linhas.append({"co_municipio": m["id"], "no_municipio": m["nome"], "co_uf": uf.get("id"),
                       "sg_uf": uf.get("sigla"), "no_regiao": (uf.get("regiao") or {}).get("nome")})
    (C.BRONZE / "ibge_municipios").mkdir(parents=True, exist_ok=True)
    pd.DataFrame(linhas).to_parquet(C.BRONZE / "ibge_municipios" / "municipios.parquet", index=False)

    import gold
    import limpeza
    limpeza.main()
    gold.main()
    return 0


if __name__ == "__main__":
    sys.exit(main())
