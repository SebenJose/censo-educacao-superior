"""As 10 consultas analíticas reescritas como pipelines de agregação do MongoDB.

Cada pipeline devolve as mesmas colunas e os mesmos números da consulta SQL equivalente
(warehouse/consultas.sql) para o mesmo recorte. Dois cuidados para os números baterem:
  * SUM ... FILTER do SQL devolve NULL quando nenhuma linha passa no filtro, e $sum devolve 0.
    O helper `soma()` conta as linhas e o $project troca 0 por null nesses casos.
  * Só são usados operadores disponíveis em qualquer cluster Atlas (inclusive M0): $match, $group,
    $project, $sort, $unwind, $facet, $lookup, $limit.

Uso:
    python -m mongodb.pipelines            # roda as 10, grava reports/consultas/<Qxx>_mongodb.csv
                                           # e o explain("executionStats") em reports/explain/
"""
from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

import pandas as pd

RAIZ = Path(__file__).resolve().parents[1]

FAIXAS_25_MAIS = ["qt_ing_25_29", "qt_ing_30_34", "qt_ing_35_39", "qt_ing_40_49", "qt_ing_50_59", "qt_ing_60_mais"]
PPI = ["qt_ing_preta", "qt_ing_parda", "qt_ing_indigena"]
INGRESSANTES = ["qt_ing", "qt_ing_fem", "qt_ing_masc", "qt_ing_diurno", "qt_ing_noturno", "qt_ing_enem",
                "qt_ing_vestibular", "qt_ing_0_17", "qt_ing_18_24", *FAIXAS_25_MAIS, "qt_ing_branca", *PPI,
                "qt_ing_amarela", "qt_ing_cornd", "qt_ing_fies", "qt_ing_prounii", "qt_ing_prounip",
                "qt_ing_reserva_vaga", "qt_ing_procescpublica", "qt_ing_procescprivada"]


# ======================================================================= helpers
def existe(campo: str) -> dict:
    return {"$gt": [f"${campo}", None]}


def tem_algum(codigos: list[str]) -> dict:
    return {"$match": {"$or": [{f"ind.{c}": {"$exists": True}} for c in codigos]}}


def valor(codigos: list[str]) -> dict:
    """Soma, dentro de um documento, os indicadores listados (ausentes contam 0)."""
    partes = [{"$ifNull": [f"$ind.{c}", 0]} for c in codigos]
    return partes[0] if len(partes) == 1 else {"$add": partes}


def presente(codigos: list[str]) -> dict:
    return {"$or": [existe(f"ind.{c}") for c in codigos]}


def soma(nome: str, codigos: list[str], cond: dict | None = None) -> dict:
    """Acumuladores de $group: soma + contagem de documentos que contribuíram."""
    ok = presente(codigos) if cond is None else {"$and": [presente(codigos), cond]}
    return {nome: {"$sum": {"$cond": [ok, valor(codigos), 0]}},
            f"_n_{nome}": {"$sum": {"$cond": [ok, 1, 0]}}}


def nulo_se_vazio(nome: str) -> dict:
    return {"$cond": [{"$gt": [f"$_n_{nome}", 0]}, f"${nome}", None]}


def pct(num, den, fator: float = 100.0) -> dict:
    """fator * num / nullif(den, 0), com NULL propagado como no SQL."""
    return {"$cond": [{"$and": [{"$ne": [num, None]}, {"$ne": [den, None]}, {"$ne": [den, 0]}]},
                      {"$multiply": [fator, {"$divide": [num, den]}]}, None]}


def chaves(**campos) -> dict:
    return {"_id": campos}


def taxa_uf() -> list[dict]:
    """Matrículas por UF × ano com a população referenciada ($lookup) — base de Q02 e Q03."""
    return [
        {"$match": {"ind.qt_mat": {"$exists": True}, "local.co_uf": {"$ne": None}}},
        {"$group": {"_id": {"ano": "$tempo.ano", "co_uf": "$local.co_uf", "sg_uf": "$local.sg_uf",
                            "chave_pop": "$chave_pop"}, "qt_mat": {"$sum": "$ind.qt_mat"}}},
        {"$lookup": {"from": "populacao_uf", "localField": "_id.chave_pop", "foreignField": "chave", "as": "pop"}},
        {"$unwind": "$pop"},
        {"$project": {"_id": 0, "ano": "$_id.ano", "sg_uf": "$_id.sg_uf", "qt_mat": 1, "populacao": "$pop.populacao",
                      "tx": {"$multiply": [100000.0, {"$divide": ["$qt_mat", "$pop.populacao"]}]}}},
    ]


# ======================================================================= pipelines
def pipelines() -> dict[str, tuple[str, list[dict]]]:
    P: dict[str, tuple[str, list[dict]]] = {}

    P["Q01"] = ("fatos_cursos", [
        tem_algum(["qt_ing", "qt_mat"]),
        {"$group": {**chaves(ano="$tempo.ano", ds_modalidade_ensino="$curso.modalidade"),
                    **soma("qt_ing", ["qt_ing"]), **soma("qt_mat", ["qt_mat"])}},
        {"$project": {"_id": 0, "ano": "$_id.ano", "ds_modalidade_ensino": "$_id.ds_modalidade_ensino",
                      "qt_ing": nulo_se_vazio("qt_ing"), "qt_mat": nulo_se_vazio("qt_mat")}},
        {"$sort": {"ano": 1, "ds_modalidade_ensino": 1}}])

    P["Q02"] = ("fatos_cursos", [
        *taxa_uf(),
        {"$sort": {"ano": 1, "tx": -1, "sg_uf": 1}},
        {"$group": {"_id": "$ano", "ufs": {"$push": "$$ROOT"}}},
        {"$unwind": {"path": "$ufs", "includeArrayIndex": "i"}},
        {"$project": {"_id": 0, "ano": "$ufs.ano", "sg_uf": "$ufs.sg_uf", "qt_mat": "$ufs.qt_mat",
                      "populacao": "$ufs.populacao", "tx_mat_100mil": "$ufs.tx", "posicao": {"$add": ["$i", 1]}}},
        {"$sort": {"ano": 1, "posicao": 1}}])

    # desvio-padrão amostral pela fórmula das somas (√[(Σx² − n·x̄²)/(n−1)]): funciona em qualquer versão
    P["Q03"] = ("fatos_cursos", [
        *taxa_uf(),
        {"$group": {"_id": "$ano", "n_ufs": {"$sum": 1}, "tx_max": {"$max": "$tx"}, "tx_min": {"$min": "$tx"},
                    "media": {"$avg": "$tx"}, "soma_q": {"$sum": {"$multiply": ["$tx", "$tx"]}}}},
        {"$project": {"_id": 0, "ano": "$_id", "n_ufs": 1, "tx_max": 1, "tx_min": 1,
                      "razao_max_min": {"$divide": ["$tx_max", "$tx_min"]},
                      "coef_variacao": {"$cond": [{"$gt": ["$n_ufs", 1]}, {"$divide": [{"$sqrt": {"$max": [0, {
                          "$divide": [{"$subtract": ["$soma_q", {"$multiply": ["$n_ufs", "$media", "$media"]}]},
                                      {"$subtract": ["$n_ufs", 1]}]}]}}, "$media"]}, None]}}},
        {"$sort": {"ano": 1}}])

    privada = {"$eq": ["$ies.rede", "Privada"]}
    P["Q04"] = ("fatos_cursos", [
        tem_algum(["qt_ing", "qt_ing_fies", "qt_ing_prounii", "qt_ing_prounip"]),
        {"$group": {**chaves(ano="$tempo.ano"), **soma("qt_ing", ["qt_ing"]),
                    **soma("qt_ing_privada", ["qt_ing"], privada), **soma("qt_ing_fies", ["qt_ing_fies"]),
                    **soma("qt_ing_prouni", ["qt_ing_prounii", "qt_ing_prounip"])}},
        {"$project": {"_id": 0, "ano": "$_id.ano", "qt_ing": nulo_se_vazio("qt_ing"),
                      "qt_ing_privada": nulo_se_vazio("qt_ing_privada"),
                      "pct_privada": pct(nulo_se_vazio("qt_ing_privada"), nulo_se_vazio("qt_ing")),
                      "qt_ing_fies": nulo_se_vazio("qt_ing_fies"), "qt_ing_prouni": nulo_se_vazio("qt_ing_prouni")}},
        {"$sort": {"ano": 1}}])

    P["Q05"] = ("fatos_cursos", [
        tem_algum(INGRESSANTES),
        {"$group": {**chaves(ano="$tempo.ano", ds_modalidade_ensino="$curso.modalidade"),
                    **soma("qt_ing", ["qt_ing"]), **soma("fem", ["qt_ing_fem"]), **soma("ppi", PPI),
                    **soma("i25", FAIXAS_25_MAIS)}},
        {"$project": {"_id": 0, "ano": "$_id.ano", "ds_modalidade_ensino": "$_id.ds_modalidade_ensino",
                      "qt_ing": nulo_se_vazio("qt_ing"),
                      "pct_fem": pct(nulo_se_vazio("fem"), nulo_se_vazio("qt_ing")),
                      "pct_ppi": pct(nulo_se_vazio("ppi"), nulo_se_vazio("qt_ing")),
                      "pct_25_mais": pct(nulo_se_vazio("i25"), nulo_se_vazio("qt_ing"))}},
        {"$sort": {"ano": 1, "ds_modalidade_ensino": 1}}])

    valida = {"$eq": ["$nota_valida", True]}
    P["Q06"] = ("enade_inscritos", [
        {"$group": {"_id": {"ano": "$tempo.ano", "ds_rede": "$ies.rede", "ds_modalidade_enade": "$modalidade_enade"},
                    "n_inscritos": {"$sum": 1},
                    "n_notas_validas": {"$sum": {"$cond": [valida, 1, 0]}},
                    "nt_ger_media": {"$avg": {"$cond": [valida, "$nt_ger", None]}},
                    "ausentes": {"$sum": {"$cond": [{"$eq": ["$presente", False]}, 1, 0]}}}},
        {"$project": {"_id": 0, "ano": "$_id.ano", "ds_rede": "$_id.ds_rede",
                      "ds_modalidade_enade": "$_id.ds_modalidade_enade", "n_inscritos": 1, "n_notas_validas": 1,
                      "nt_ger_media": 1, "pct_ausentes": pct("$ausentes", "$n_inscritos")}},
        {"$sort": {"ano": 1, "ds_rede": 1, "ds_modalidade_enade": 1}}])

    P["Q07"] = ("fatos_cursos", [
        {"$match": {"ind.qt_mat": {"$exists": True}}},
        {"$group": {"_id": {"area": "$curso.area_especifica", "ano": "$tempo.ano"}, "qt_mat": {"$sum": "$ind.qt_mat"}}},
        {"$facet": {"lim": [{"$group": {"_id": None, "a0": {"$min": "$_id.ano"}, "a1": {"$max": "$_id.ano"}}}],
                    "m": [{"$match": {"_id.area": {"$ne": None}}}]}},
        {"$unwind": "$lim"}, {"$unwind": "$m"},
        {"$project": {"area": "$m._id.area", "ano": "$m._id.ano", "qt_mat": "$m.qt_mat",
                      "ini": {"$eq": ["$m._id.ano", "$lim.a0"]}, "fim": {"$eq": ["$m._id.ano", "$lim.a1"]}}},
        {"$match": {"$or": [{"ini": True}, {"fim": True}]}},
        {"$group": {"_id": "$area",
                    "qt_mat_inicio": {"$sum": {"$cond": ["$ini", "$qt_mat", 0]}},
                    "qt_mat_fim": {"$sum": {"$cond": ["$fim", "$qt_mat", 0]}},
                    "tem_ini": {"$max": "$ini"}, "tem_fim": {"$max": "$fim"}}},
        {"$match": {"tem_ini": True, "tem_fim": True}},
        {"$project": {"_id": 0, "area": "$_id", "qt_mat_inicio": 1, "qt_mat_fim": 1,
                      "variacao": {"$subtract": ["$qt_mat_fim", "$qt_mat_inicio"]},
                      "pct_variacao": pct({"$subtract": ["$qt_mat_fim", "$qt_mat_inicio"]}, "$qt_mat_inicio")}},
        {"$sort": {"variacao": -1, "area": 1}}, {"$limit": 10}])

    P["Q08"] = ("fatos_cursos", [
        tem_algum(["qt_sit_desvinculado", "qt_mat"]),
        {"$group": {**chaves(ano="$tempo.ano", ds_rede="$ies.rede", ds_modalidade_ensino="$curso.modalidade"),
                    **soma("qt_desvinculado", ["qt_sit_desvinculado"]), **soma("qt_mat", ["qt_mat"]),
                    **soma("den", ["qt_sit_desvinculado", "qt_mat"])}},
        {"$project": {"_id": 0, "ano": "$_id.ano", "ds_rede": "$_id.ds_rede",
                      "ds_modalidade_ensino": "$_id.ds_modalidade_ensino",
                      "qt_desvinculado": nulo_se_vazio("qt_desvinculado"), "qt_mat": nulo_se_vazio("qt_mat"),
                      "tx_desvinculacao": pct(nulo_se_vazio("qt_desvinculado"), nulo_se_vazio("den"))}},
        {"$sort": {"ano": 1, "ds_rede": 1, "ds_modalidade_ensino": 1}}])

    P["Q09"] = ("fatos_cursos", [
        tem_algum(["qt_mat_fem", "qt_mat_masc"]),
        {"$group": {**chaves(ano="$tempo.ano", no_cine_area_geral="$curso.area_geral"),
                    **soma("qt_mat_fem", ["qt_mat_fem"]), **soma("qt_mat_masc", ["qt_mat_masc"]),
                    **soma("den", ["qt_mat_fem", "qt_mat_masc"])}},
        {"$project": {"_id": 0, "ano": "$_id.ano", "no_cine_area_geral": "$_id.no_cine_area_geral",
                      "qt_mat_fem": nulo_se_vazio("qt_mat_fem"), "qt_mat_masc": nulo_se_vazio("qt_mat_masc"),
                      "pct_fem": pct(nulo_se_vazio("qt_mat_fem"), nulo_se_vazio("den"))}},
        {"$sort": {"ano": 1, "no_cine_area_geral": 1}}])

    interior = {"$eq": ["$local.capital", False]}
    capital = {"$eq": ["$local.capital", True]}
    P["Q10"] = ("fatos_cursos", [
        {"$match": {"ind.qt_mat": {"$exists": True}, "local.tipo": "Município"}},
        {"$group": {**chaves(ano="$tempo.ano", no_regiao="$local.regiao"),
                    **soma("qt_mat_interior", ["qt_mat"], interior), **soma("qt_mat_capital", ["qt_mat"], capital),
                    **soma("tot", ["qt_mat"])}},
        {"$project": {"_id": 0, "ano": "$_id.ano", "no_regiao": "$_id.no_regiao",
                      "qt_mat_interior": nulo_se_vazio("qt_mat_interior"),
                      "qt_mat_capital": nulo_se_vazio("qt_mat_capital"),
                      "pct_interior": pct(nulo_se_vazio("qt_mat_interior"), nulo_se_vazio("tot"))}},
        {"$sort": {"ano": 1, "no_regiao": 1}}])
    return P


# ======================================================================= execução
def executar(db, nome: str) -> tuple[pd.DataFrame, float]:
    colecao, pipe = pipelines()[nome]
    t0 = time.perf_counter()
    docs = list(db[colecao].aggregate(pipe, allowDiskUse=True))
    dt = time.perf_counter() - t0
    return pd.DataFrame(docs), dt


def _procurar(obj, chave):
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k == chave:
                yield v
            yield from _procurar(v, chave)
    elif isinstance(obj, list):
        for v in obj:
            yield from _procurar(v, chave)


def explicar(db, nome: str) -> tuple[dict, float | None]:
    """explain('executionStats') do pipeline: plano e tempo de execução no servidor (ms)."""
    colecao, pipe = pipelines()[nome]
    plano = db.command("explain", {"aggregate": colecao, "pipeline": pipe, "cursor": {}},
                       verbosity="executionStats")
    tempos = [v for v in _procurar(plano, "executionTimeMillis") if isinstance(v, (int, float))]
    if not tempos:
        tempos = [v for v in _procurar(plano, "executionTimeMillisEstimate") if isinstance(v, (int, float))]
    return plano, (max(tempos) if tempos else None)


def verificar_indices(db) -> dict:
    """Confere com explain() se o índice composto (tempo.ano, local.sg_uf) é usado num filtro do painel."""
    plano = db.fatos_cursos.find({"tempo.ano": {"$gte": 2020}, "local.sg_uf": "PR"}).explain()
    estagios = list(_procurar(plano.get("queryPlanner", {}).get("winningPlan", {}), "stage"))
    indices = list(_procurar(plano.get("queryPlanner", {}).get("winningPlan", {}), "indexName"))
    return {"filtro": "{tempo.ano >= 2020, local.sg_uf = 'PR'}", "estagios": estagios, "indices": indices,
            "usa_indice": "IXSCAN" in estagios}


def conectar(leitura: bool = True):
    from pymongo import MongoClient
    from mongodb.carga import BANCO_PADRAO, carregar_env
    carregar_env()
    uri = os.environ.get("MONGODB_URI_LEITURA" if leitura else "MONGODB_URI") or os.environ["MONGODB_URI"]
    return MongoClient(uri)[os.environ.get("MONGODB_DB", BANCO_PADRAO)]


def main(db=None) -> int:
    sys.path.insert(0, str(RAIZ))
    db = db if db is not None else conectar()
    (RAIZ / "reports" / "consultas").mkdir(parents=True, exist_ok=True)
    (RAIZ / "reports" / "explain").mkdir(parents=True, exist_ok=True)
    for nome in pipelines():
        df, dt = executar(db, nome)
        df.to_csv(RAIZ / "reports" / "consultas" / f"{nome}_mongodb.csv", index=False)
        print(f"{nome}: {len(df)} linhas em {dt * 1000:.0f} ms")
    try:
        for nome in ("Q01", "Q02", "Q06"):
            plano, ms = explicar(db, nome)
            (RAIZ / "reports" / "explain" / f"{nome}_mongodb.json").write_text(
                json.dumps(plano, default=str, indent=1), encoding="utf-8")
            print(f"explain {nome}: {ms} ms no servidor")
        idx = verificar_indices(db)
        (RAIZ / "reports" / "explain" / "mongodb_indices.json").write_text(json.dumps(idx, indent=1), encoding="utf-8")
        print(f"índice composto usado no filtro do painel: {idx['usa_indice']} ({idx['indices']})")
    except Exception as e:  # mongomock não implementa explain
        print(f"(explain indisponível: {type(e).__name__})")
    return 0


if __name__ == "__main__":
    sys.path.insert(0, str(RAIZ))
    sys.exit(main())
