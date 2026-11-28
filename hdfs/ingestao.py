"""Etapa 1 da Parte 2 – ingestão dos dados brutos na camada Bronze do HDFS.

Adapta a coleta da Parte 1 (src/coleta.py): os ZIPs oficiais do INEP e os JSONs do IBGE são
baixados com as mesmas funções (repetição, verificação de arquivos já baixados, certificado do
INEP) e os arquivos de dados de dentro de cada ZIP são copiados **byte a byte** para o HDFS:

    /datalake/bronze/<tabela>/ano=AAAA/<arquivo original>      (CSV/TXT em latin-1, separador ';')
    /datalake/bronze/<tabela>/ano=AAAA/_ingestao.json          (data de ingestão, arquivo de origem, MD5)
    /datalake/bronze/ibge/<arquivo>.json                       (respostas originais das APIs do IBGE)
    /datalake/bronze/_manifesto.csv                            (uma linha por arquivo ingerido)

A Bronze nunca é alterada: nada de conversão de encoding, de Parquet ou de limpeza aqui.
Arquivos que começam com "_" são ignorados pelo Spark ao ler a pasta.

Uso (dentro do contêiner jupyter, na raiz do repositório):
    python -m hdfs.ingestao                 # baixa o que faltar e envia tudo ao HDFS
    python -m hdfs.ingestao --forcar        # reenvia mesmo o que já está no HDFS
    python -m hdfs.ingestao --sem-download  # usa só os arquivos já presentes em data/bronze/raw
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import sys
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from spark import comum as K  # noqa: E402
from spark.comum import C  # noqa: E402

# tabela da Bronze -> (como achar o membro no ZIP)
MEMBROS_CENSO = {"censo_cursos": lambda n: "CURSOS" in n.upper() and n.upper().endswith(".CSV"),
                 "censo_ies": lambda n: "_IES_" in n.upper() and n.upper().endswith(".CSV")}
MEMBROS_ENADE = {tabela: (lambda arq: (lambda n: n.lower().endswith(f"_{arq}.txt")))(arq)
                 for arq, tabela in C.ENADE_ARQUIVOS.items()}
FONTES_IBGE = {
    "sidra_6579_estimativas.json": C.URL_SIDRA_ESTIMATIVAS,
    "sidra_4709_censo2022.json": C.URL_SIDRA_CENSO2022,
    "sidra_1378_censo2010.json": C.URL_SIDRA_CENSO2010,
    "municipios.json": C.URL_IBGE_MUNICIPIOS,
    "malha_uf.geojson": C.URL_IBGE_MALHA_UF,
}


class LeitorComHash(io.RawIOBase):
    """Envolve um arquivo binário calculando o MD5 do que passa por ele."""

    def __init__(self, f):
        self.f, self.md5 = f, hashlib.md5()

    def read(self, n=-1):
        b = self.f.read(n)
        self.md5.update(b)
        return b


def agora() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def garantir_downloads(sem_download: bool) -> None:
    """Baixa os ZIPs e JSONs que ainda não estão em data/bronze/raw (funções da Parte 1)."""
    if sem_download:
        return
    import coleta  # src/coleta.py da Parte 1
    s = coleta.sessao()
    for ano in C.ANOS_CENSO:
        url = C.URL_CENSO.format(ano=ano)
        coleta.baixar(s, url, C.RAW_CENSO / Path(url).name)
    for url in C.URL_ENADE.values():
        coleta.baixar(s, url, C.RAW_ENADE / Path(url).name)
    C.RAW_IBGE.mkdir(parents=True, exist_ok=True)
    for nome, url in FONTES_IBGE.items():
        destino = C.RAW_IBGE / nome
        if not destino.exists():
            destino.write_text(json.dumps(coleta.get_json(s, url), ensure_ascii=False), encoding="utf-8")


def enviar_membro(zpath: Path, membro: str, tabela: str, ano: int, url: str, forcar: bool) -> dict:
    nome = Path(membro.replace("\\", "/")).name
    pasta = f"{K.BRONZE}/{tabela}/ano={ano}"
    destino = f"{pasta}/{nome}"
    with zipfile.ZipFile(zpath) as zf:
        info_zip = zf.getinfo(membro)
        if not forcar and K.existe(destino) and K.tamanho(destino) == info_zip.file_size:
            print(f"  {tabela} {ano}: já está no HDFS ({info_zip.file_size / 1e6:,.1f} MB)")
            meta = json.loads(ler_texto(f"{pasta}/_ingestao.json") or "{}")
            return meta or {"tabela": tabela, "ano": ano, "caminho": destino, "bytes": info_zip.file_size}
        K.remover(pasta)
        with zf.open(membro) as src:
            leitor = LeitorComHash(src)
            n = K.gravar_stream(leitor, destino)
    meta = {"tabela": tabela, "ano": ano, "caminho": destino, "bytes": n,
            "md5_arquivo": leitor.md5.hexdigest(), "arquivo_origem": zpath.name, "membro_zip": membro,
            "url": url, "encoding_origem": "latin-1", "separador": ";", "data_ingestao": agora()}
    K.gravar_texto(json.dumps(meta, ensure_ascii=False, indent=2), f"{pasta}/_ingestao.json")
    print(f"  {tabela} {ano}: {n / 1e6:,.1f} MB → {destino}")
    return meta


def ler_texto(caminho: str) -> str | None:
    if not K.existe(caminho):
        return None
    if K.eh_hdfs(caminho):
        return K.hdfs("-cat", caminho).stdout
    return K.local(caminho).read_text(encoding="utf-8")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--forcar", action="store_true")
    ap.add_argument("--sem-download", action="store_true")
    a = ap.parse_args(argv)

    print(f"Bronze: {K.BRONZE}")
    garantir_downloads(a.sem_download)
    manifesto: list[dict] = []

    for ano in C.ANOS_CENSO:
        url = C.URL_CENSO.format(ano=ano)
        zpath = C.RAW_CENSO / Path(url).name
        if not zpath.exists():
            print(f"  [aviso] {zpath.name} não encontrado; pulando")
            continue
        with zipfile.ZipFile(zpath) as zf:
            nomes = zf.namelist()
        for tabela, achar in MEMBROS_CENSO.items():
            membro = next((n for n in nomes if achar(n)), None)
            if membro:
                manifesto.append(enviar_membro(zpath, membro, tabela, ano, url, a.forcar))

    for ano, url in C.URL_ENADE.items():
        zpath = C.RAW_ENADE / Path(url).name
        if not zpath.exists():
            print(f"  [aviso] {zpath.name} não encontrado; pulando")
            continue
        with zipfile.ZipFile(zpath) as zf:
            nomes = zf.namelist()
        for tabela, achar in MEMBROS_ENADE.items():
            membro = next((n for n in nomes if achar(n)), None)
            if membro:
                manifesto.append(enviar_membro(zpath, membro, tabela, ano, url, a.forcar))

    for nome, url in FONTES_IBGE.items():
        origem = C.RAW_IBGE / nome
        if not origem.exists():
            print(f"  [aviso] {nome} não encontrado; pulando")
            continue
        destino = f"{K.BRONZE}/ibge/{nome}"
        with open(origem, "rb") as f:
            leitor = LeitorComHash(f)
            n = K.gravar_stream(leitor, destino)
        manifesto.append({"tabela": "ibge", "ano": None, "caminho": destino, "bytes": n,
                          "md5_arquivo": leitor.md5.hexdigest(), "arquivo_origem": nome, "url": url,
                          "encoding_origem": "utf-8", "data_ingestao": agora()})
        print(f"  ibge: {nome} ({n / 1e3:,.0f} kB)")

    df = pd.DataFrame(manifesto)
    df.to_csv(K.REPORTS / "manifesto_bronze.csv", index=False)
    K.gravar_texto(df.to_csv(index=False), f"{K.BRONZE}/_manifesto.csv")
    print(f"\n{len(df)} arquivos, {df.bytes.sum() / 1e9:,.2f} GB na Bronze "
          f"(manifesto em reports/manifesto_bronze.csv)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
