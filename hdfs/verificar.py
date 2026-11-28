"""Verifica replicação e distribuição dos blocos no HDFS (hdfs fsck) e registra o resultado.

Uso (no contêiner jupyter):
    python -m hdfs.verificar                 # /datalake inteiro
    python -m hdfs.verificar /datalake/bronze

Saídas: reports/hdfs_fsck.txt (saída completa) e reports/hdfs_resumo.csv (uma linha por caminho).
"""
from __future__ import annotations

import re
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

REPORTS = Path(__file__).resolve().parents[1] / "reports"
CAMPOS = {
    "total_bytes": r"Total size:\s+(\d+) B",
    "arquivos": r"Total files:\s+(\d+)",
    "diretorios": r"Total dirs:\s+(\d+)",
    "blocos": r"Total blocks \(validated\):\s+(\d+)",
    "replicacao_media": r"Average block replication:\s+([\d.]+)",
    "blocos_sub_replicados": r"Under-replicated blocks:\s+(\d+)",
    "blocos_corrompidos": r"Corrupt blocks:\s+(\d+)",
    "blocos_faltando": r"Missing blocks:\s+(\d+)",
    "datanodes": r"Number of data-nodes:\s+(\d+)",
    "fator_replicacao_padrao": r"Default replication factor:\s+(\d+)",
}


def fsck(caminho: str) -> tuple[dict, str]:
    saida = subprocess.run(["hdfs", "fsck", caminho, "-files", "-blocks", "-locations"],
                           capture_output=True, text=True).stdout
    linha = {"caminho": caminho, "data": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    for campo, rx in CAMPOS.items():
        m = re.search(rx, saida)
        linha[campo] = float(m.group(1)) if m and "." in m.group(1) else (int(m.group(1)) if m else None)
    linha["status"] = "HEALTHY" if "is HEALTHY" in saida else "VERIFICAR"
    # distribuição: quantos blocos cada DataNode guarda
    nos = re.findall(r"DatanodeInfoWithStorage\[([\d.]+):\d+", saida)
    for no, n in pd.Series(nos).value_counts().items():
        linha[f"blocos_no_{no}"] = int(n)
    return linha, saida


def main(argv=None) -> int:
    caminhos = (argv or sys.argv[1:]) or ["/datalake/bronze", "/datalake/silver", "/datalake/gold"]
    linhas, textos = [], []
    for c in caminhos:
        linha, texto = fsck(c)
        linhas.append(linha)
        textos.append(f"===== {c} =====\n{texto}")
        print(f"{c}: {linha['status']} | {linha['total_bytes'] or 0:,} B | {linha['arquivos']} arquivos | "
              f"{linha['blocos']} blocos | replicação média {linha['replicacao_media']}")
    (REPORTS / "hdfs_fsck.txt").write_text("\n".join(textos), encoding="utf-8")
    pd.DataFrame(linhas).to_csv(REPORTS / "hdfs_resumo.csv", index=False)
    return 0


if __name__ == "__main__":
    sys.exit(main())
