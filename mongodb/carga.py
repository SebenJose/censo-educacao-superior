"""Carga do data warehouse no MongoDB Atlas (modelo de documentos) a partir de data/servico/*.parquet.

Modelo (banco dw_censo_superior):
  fatos_cursos      1 documento por oferta de curso × ano (o mesmo recorte da fato do Supabase).
                    Dimensões EMBUTIDAS (tempo, local, curso, ies) e os indicadores num subdocumento
                    `ind` ({qt_mat: 41, qt_mat_fem: 30, ...}, só os não nulos/não zero).
                    Por quê: todas as consultas leem as dimensões junto com a fato; embutir evita
                    $lookup em cada consulta e junta os ~30 indicadores de uma oferta num documento
                    só (≈ 30× menos documentos que a fato longa do Postgres).
  enade_inscritos   1 documento por inscrito do ENADE (recorte), com curso, IES e local embutidos.
  populacao_uf      REFERENCIADA: muda por UF × ano e é compartilhada por milhares de ofertas; as
                    taxas por 100 mil hab. usam $lookup (432 documentos).
  dim_curso, dim_ies, dim_local, dim_indicador   dimensões completas, para consulta e $lookup.
  agg_*             agregados completos da Gold (usados pelo painel).

Variáveis (.env):  MONGODB_URI (usuário com escrita), MONGODB_DB (padrão dw_censo_superior)
Uso:  python -m mongodb.carga
"""
from __future__ import annotations

import math
import os
from decimal import Decimal
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
from pymongo import ASCENDING, MongoClient

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))
from benchmarks.registro import registrar  # noqa: E402

SERVICO = RAIZ / "data" / "servico"
BANCO_PADRAO = "dw_censo_superior"
LOTE = 5_000

INDICES = {
    "fatos_cursos": [[("tempo.ano", 1), ("local.sg_uf", 1)], [("curso.modalidade", 1), ("tempo.ano", 1)],
                     [("local.regiao", 1), ("tempo.ano", 1)], [("ies.rede", 1), ("tempo.ano", 1)]],
    "enade_inscritos": [[("tempo.ano", 1), ("ies.rede", 1), ("modalidade_enade", 1)]],
    "populacao_uf": [[("chave", 1)], [("ano", 1), ("co_uf", 1)]],
    "agg_painel": [[("ano", 1), ("sg_uf", 1), ("ds_modalidade_ensino", 1)], [("no_regiao", 1), ("ano", 1)]],
    "agg_uf_ano": [[("ano", 1), ("sg_uf", 1)]],
    "dim_curso": [[("sk_curso", 1)]], "dim_local": [[("sk_local", 1)]], "dim_ies": [[("sk_ies", 1)]],
}


def carregar_env() -> None:
    try:
        from dotenv import load_dotenv
        load_dotenv(RAIZ / ".env")
    except ImportError:
        pass


def ler(nome: str) -> pd.DataFrame:
    return pd.read_parquet(SERVICO / f"{nome}.parquet", dtype_backend="numpy_nullable")


def limpo(v):
    """Converte tipos numpy/pandas para tipos BSON e descarta nulos."""
    if v is None or (isinstance(v, float) and math.isnan(v)) or v is pd.NA or v is pd.NaT:
        return None
    if isinstance(v, (np.integer,)):
        return int(v)
    if isinstance(v, Decimal):
        return float(v)
    if isinstance(v, (np.floating,)):
        return None if np.isnan(v) else float(v)
    if isinstance(v, (np.bool_,)):
        return bool(v)
    if hasattr(v, "isoformat") and not isinstance(v, str):
        return pd.Timestamp(v).to_pydatetime()
    return v


def registros(df: pd.DataFrame) -> list[dict]:
    cols = list(df.columns)
    return [{c: limpo(v) for c, v in zip(cols, linha) if limpo(v) is not None}
            for linha in df.itertuples(index=False, name=None)]


def docs_fatos(dim: dict[str, pd.DataFrame]) -> list[dict]:
    fato = ler("fato_indicadores")
    ind = dim["dim_indicador"].set_index("sk_indicador")["codigo"]
    fato["codigo"] = fato["sk_indicador"].map(ind)
    chaves = fato.groupby("id_oferta")[["sk_tempo", "sk_local", "sk_curso", "sk_ies"]].first()
    largo = fato.pivot_table(index="id_oferta", columns="codigo", values="quantidade", aggfunc="sum")
    t = dim["dim_tempo"].set_index("sk_tempo")
    loc = dim["dim_local"].set_index("sk_local")
    cur = dim["dim_curso"].set_index("sk_curso")
    ies = dim["dim_ies"].set_index("sk_ies")
    docs = []
    for id_oferta, k in chaves.iterrows():
        tt, ll, cc, ee = t.loc[k.sk_tempo], loc.loc[k.sk_local], cur.loc[k.sk_curso], ies.loc[k.sk_ies]
        linha = largo.loc[id_oferta]
        doc = {
            "_id": int(id_oferta),
            "tempo": {"ano": int(tt.ano), "quadrienio": tt.quadrienio, "pandemia": bool(tt.fl_pandemia)},
            "local": {"tipo": ll.tipo_local, "co_municipio": limpo(ll.co_municipio), "municipio": limpo(ll.no_municipio),
                      "capital": bool(ll.in_capital), "co_uf": limpo(ll.co_uf), "sg_uf": ll.sg_uf,
                      "uf": ll.no_uf, "regiao": ll.no_regiao},
            "curso": {"co_curso": limpo(cc.co_curso), "nome": limpo(cc.no_curso),
                      "area_geral": limpo(cc.no_cine_area_geral), "area_especifica": limpo(cc.no_cine_area_especifica),
                      "rotulo": limpo(cc.no_cine_rotulo), "grau": limpo(cc.ds_grau_academico),
                      "modalidade": limpo(cc.ds_modalidade_ensino)},
            "ies": {"co_ies": limpo(ee.co_ies), "categoria": limpo(ee.ds_categoria_administrativa),
                    "rede": limpo(ee.ds_rede), "organizacao": limpo(ee.ds_organizacao_academica)},
            "ind": {c: int(v) for c, v in linha.items() if not pd.isna(v)},
        }
        if limpo(ll.co_uf) is not None:   # referência para a população (coleção populacao_uf)
            doc["chave_pop"] = f"{int(tt.ano)}-{int(ll.co_uf)}"
        doc["local"] = {k_: v for k_, v in doc["local"].items() if v is not None}
        doc["curso"] = {k_: v for k_, v in doc["curso"].items() if v is not None}
        doc["ies"] = {k_: v for k_, v in doc["ies"].items() if v is not None}
        docs.append(doc)
    return docs


def docs_enade(dim: dict[str, pd.DataFrame]) -> list[dict]:
    e = ler("fato_enade")
    t = dim["dim_tempo"].set_index("sk_tempo")
    loc = dim["dim_local"].set_index("sk_local")
    cur = dim["dim_curso"].set_index("sk_curso")
    ies = dim["dim_ies"].set_index("sk_ies")
    docs = []
    for r in e.itertuples(index=False):
        cc, ee, ll = cur.loc[r.sk_curso], ies.loc[r.sk_ies], loc.loc[r.sk_local]
        d = {"tempo": {"ano": int(t.loc[r.sk_tempo].ano)},
             "curso": {"co_curso": limpo(r.co_curso), "area_geral": limpo(cc.no_cine_area_geral),
                       "grupo": limpo(r.co_grupo)},
             "ies": {"co_ies": limpo(ee.co_ies), "rede": limpo(ee.ds_rede),
                     "categoria": limpo(ee.ds_categoria_administrativa)},
             "local": {"sg_uf": ll.sg_uf, "regiao": ll.no_regiao},
             "modalidade_enade": limpo(r.ds_modalidade_enade), "presenca": limpo(r.ds_presenca),
             "presente": limpo(r.fl_presente), "nota_valida": limpo(r.fl_nota_valida),
             "nt_ger": limpo(r.nt_ger), "nt_fg": limpo(r.nt_fg), "nt_ce": limpo(r.nt_ce)}
        for sub in ("curso", "ies"):
            d[sub] = {k: v for k, v in d[sub].items() if v is not None}
        docs.append({k: v for k, v in d.items() if v is not None})
    return docs


def inserir(db, nome: str, docs: list[dict]) -> float:
    db.drop_collection(nome)
    t0 = time.perf_counter()
    for i in range(0, len(docs), LOTE):
        db[nome].insert_many(docs[i:i + LOTE], ordered=False)
    return time.perf_counter() - t0


def tamanhos(db) -> pd.DataFrame:
    linhas = []
    for nome in sorted(db.list_collection_names()):
        s = db.command("collStats", nome)
        linhas.append({"servico": "mongodb_atlas", "objeto": nome, "tipo": "coleção",
                       "bytes_total": s.get("storageSize", 0) + s.get("totalIndexSize", 0),
                       "bytes_tabela": s.get("size", 0), "bytes_indices": s.get("totalIndexSize", 0),
                       "linhas_estimadas": s.get("count", 0), "bytes_armazenamento": s.get("storageSize", 0)})
    st = db.command("dbStats")
    linhas.append({"servico": "mongodb_atlas", "objeto": "(banco inteiro: dbStats dataSize + indexSize)",
                   "tipo": "banco", "bytes_total": st.get("dataSize", 0) + st.get("indexSize", 0),
                   "bytes_tabela": st.get("dataSize", 0), "bytes_indices": st.get("indexSize", 0),
                   "bytes_armazenamento": st.get("storageSize", 0)})
    return pd.DataFrame(linhas)


def main(cliente=None) -> int:
    carregar_env()
    if cliente is None:
        uri = os.environ.get("MONGODB_URI")
        if not uri:
            print("Defina MONGODB_URI no .env (ver .env.example)")
            return 1
        cliente = MongoClient(uri)
    db = cliente[os.environ.get("MONGODB_DB", BANCO_PADRAO)]
    t_total = time.perf_counter()
    dim = {n: ler(n) for n in ("dim_tempo", "dim_local", "dim_curso", "dim_ies", "dim_indicador")}
    tempos, n_docs = {}, {}
    print("  montando documentos...")
    colecoes = {"fatos_cursos": docs_fatos(dim), "enade_inscritos": docs_enade(dim),
                "populacao_uf": [{**d, "chave": f"{d['ano']}-{d['co_uf']}"} for d in registros(ler("ref_populacao_uf"))]}
    for n in ("dim_curso", "dim_ies", "dim_local", "dim_indicador", "dim_tempo"):
        colecoes[n] = registros(dim[n])
    for n in ("agg_painel", "agg_brasil_ano", "agg_uf_ano", "agg_perfil_ingressantes", "agg_area_ano",
              "agg_enade_resumo", "agg_enade_curso"):
        colecoes[n] = registros(ler(n))
    for nome, docs in colecoes.items():
        tempos[nome] = inserir(db, nome, docs)
        n_docs[nome] = len(docs)
        print(f"  {nome}: {len(docs):,} documentos em {tempos[nome]:.1f}s")
    t0 = time.perf_counter()
    for nome, lista in INDICES.items():
        for campos in lista:
            db[nome].create_index([(c, ASCENDING) for c, _ in campos])
    print(f"  índices: {time.perf_counter() - t0:.1f}s")
    total = time.perf_counter() - t_total
    try:
        tam = tamanhos(db)
        arq = RAIZ / "reports" / "servico_tamanhos.csv"
        antigo = pd.read_csv(arq) if arq.exists() else pd.DataFrame()
        if len(antigo):
            antigo = antigo[antigo["servico"] != "mongodb_atlas"]
        pd.concat([antigo, tam], ignore_index=True).to_csv(arq, index=False)
        mb = tam.loc[tam.tipo == "banco", "bytes_total"].iloc[0] / 2**20
    except Exception as e:  # mongomock não implementa collStats/dbStats
        print(f"  (tamanho não medido: {e})")
        mb = None
    print(f"\nMongoDB: {sum(n_docs.values()):,} documentos em {total:.1f}s" + (f"; {mb:,.1f} MB" if mb else ""))
    registrar(experimento="E12", tecnologia="mongodb_atlas", formato="documento", fracao_dados="recorte",
              executores="-", repeticao=1, tempo_s=round(total, 3), linhas_entrada=sum(n_docs.values()),
              tamanho_mb=round(mb, 1) if mb else "", observacao="carga completa via insert_many em lotes de 5000")
    return 0


if __name__ == "__main__":
    sys.exit(main())
