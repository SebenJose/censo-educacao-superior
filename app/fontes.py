"""Acesso aos dados do painel: as mesmas consultas no Supabase (SQL) e no MongoDB Atlas (pipelines).

Os filtros (período, região/UF e modalidade) entram na própria consulta ao banco — WHERE no Postgres
e $match no MongoDB —, então só o resultado agregado viaja pela rede. Cada método devolve
(DataFrame, milissegundos), e os dois bancos devolvem as mesmas colunas e os mesmos números.
"""
from __future__ import annotations

import time
from decimal import Decimal
from dataclasses import dataclass, field

import pandas as pd

UF_CODIGO = {"RO": 11, "AC": 12, "AM": 13, "RR": 14, "PA": 15, "AP": 16, "TO": 17, "MA": 21, "PI": 22, "CE": 23,
             "RN": 24, "PB": 25, "PE": 26, "AL": 27, "SE": 28, "BA": 29, "MG": 31, "ES": 32, "RJ": 33, "SP": 35,
             "PR": 41, "SC": 42, "RS": 43, "MS": 50, "MT": 51, "GO": 52, "DF": 53}


@dataclass(frozen=True)
class Filtros:
    ano_ini: int
    ano_fim: int
    regioes: tuple[str, ...] = ()
    ufs: tuple[str, ...] = ()
    modalidades: tuple[str, ...] = ()
    redes: tuple[str, ...] = field(default=())


def _cronometrar(fn):
    def envolto(self, *a, **k):
        t0 = time.perf_counter()
        df = fn(self, *a, **k)
        return df, 1000 * (time.perf_counter() - t0)
    envolto.__name__ = fn.__name__
    return envolto


# ======================================================================= Supabase (PostgreSQL)
class FontePostgres:
    nome = "Supabase (PostgreSQL)"

    def __init__(self, conn):
        self.conn = conn

    def _where(self, f: Filtros, prefixo: str = "") -> tuple[str, list]:
        p = prefixo
        cond, args = [f"{p}ano between %s and %s"], [f.ano_ini, f.ano_fim]
        for col, valores in ((f"{p}no_regiao", f.regioes), (f"{p}sg_uf", f.ufs),
                             (f"{p}ds_modalidade_ensino", f.modalidades), (f"{p}ds_rede", f.redes)):
            if valores:
                cond.append(f"{col} = any(%s)")
                args.append(list(valores))
        return " and ".join(cond), args

    def _df(self, sql: str, args) -> pd.DataFrame:
        with self.conn.cursor() as cur:
            cur.execute(sql, args)
            df = pd.DataFrame(cur.fetchall(), columns=[d.name for d in cur.description])
        for c in df.columns:  # SUM(bigint) volta como numeric (Decimal) no psycopg
            if df[c].map(lambda v: isinstance(v, Decimal)).any():
                df[c] = df[c].astype(float)
        return df

    @_cronometrar
    def indicadores(self, f: Filtros) -> pd.DataFrame:
        w, a = self._where(f)
        return self._df(f"""select sum(qt_ing) as qt_ing, sum(qt_mat) filter (where ano = %s) as qt_mat_ultimo_ano,
                               sum(qt_conc) as qt_conc, sum(qt_desvinculado) as qt_desvinculado,
                               sum(qt_ing_fem) as qt_ing_fem,
                               sum(qt_mat) filter (where ano = %s and ds_modalidade_ensino = 'EAD') as qt_mat_ead_ultimo_ano
                            from dw.agg_painel where {w}""", [f.ano_fim, f.ano_fim, *a])

    @_cronometrar
    def serie(self, f: Filtros) -> pd.DataFrame:
        w, a = self._where(f)
        return self._df(f"""select ano, ds_modalidade_ensino, sum(qt_ing) as qt_ing, sum(qt_mat) as qt_mat
                            from dw.agg_painel where {w} group by 1, 2 order by 1, 2""", a)

    @_cronometrar
    def por_uf(self, f: Filtros) -> pd.DataFrame:
        w, a = self._where(Filtros(f.ano_fim, f.ano_fim, f.regioes, f.ufs, f.modalidades, f.redes))
        return self._df(f"""select sg_uf, no_regiao, sum(qt_mat) as qt_mat, max(populacao) as populacao
                            from dw.agg_painel where {w} and populacao is not null
                            group by 1, 2 order by 1""", a)

    @_cronometrar
    def por_rede(self, f: Filtros) -> pd.DataFrame:
        w, a = self._where(f)
        return self._df(f"""select ano, ds_rede, sum(qt_ing) as qt_ing, sum(qt_mat) as qt_mat
                            from dw.agg_painel where {w} group by 1, 2 order by 1, 2""", a)

    @_cronometrar
    def perfil(self, f: Filtros) -> pd.DataFrame:
        w, a = self._where(f)
        return self._df(f"""select ano, sum(qt_ing) as qt_ing, sum(qt_ing_fem) as qt_ing_fem,
                                   sum(qt_ing_ppi) as qt_ing_ppi, sum(qt_ing_25_mais) as qt_ing_25_mais,
                                   sum(qt_desvinculado) as qt_desvinculado, sum(qt_mat) as qt_mat
                            from dw.agg_painel where {w} group by 1 order by 1""", a)

    @_cronometrar
    def top_municipios(self, f: Filtros, n: int = 10) -> pd.DataFrame:
        """Detalhe a partir da fato (recorte): municípios com mais matrículas no último ano do período."""
        w, a = self._where(Filtros(f.ano_fim, f.ano_fim, f.regioes, f.ufs, f.modalidades, f.redes), "x.")
        return self._df(f"""
            select x.no_municipio, x.sg_uf, sum(x.quantidade) as qt_mat
            from (select t.ano, l.no_municipio, l.sg_uf, l.no_regiao, c.ds_modalidade_ensino, e.ds_rede, f.quantidade
                  from dw.fato_indicadores f
                  join dw.dim_tempo t on t.sk_tempo = f.sk_tempo
                  join dw.dim_local l on l.sk_local = f.sk_local
                  join dw.dim_curso c on c.sk_curso = f.sk_curso
                  join dw.dim_ies e on e.sk_ies = f.sk_ies
                  join dw.dim_indicador i on i.sk_indicador = f.sk_indicador
                  where i.codigo = 'qt_mat' and l.tipo_local = 'Município') x
            where {w}
            group by 1, 2 order by 3 desc, 1 limit %s""", [*a, n])

    def anos(self) -> tuple[int, int]:
        with self.conn.cursor() as cur:
            cur.execute("select min(ano), max(ano) from dw.agg_painel")
            return cur.fetchone()


# ======================================================================= MongoDB Atlas
class FonteMongo:
    nome = "MongoDB Atlas"

    def __init__(self, db):
        self.db = db

    @staticmethod
    def _match(f: Filtros, prefixo: str = "", ano: str = "ano", mapa: dict | None = None) -> dict:
        mapa = mapa or {"regiao": "no_regiao", "uf": "sg_uf", "modalidade": "ds_modalidade_ensino", "rede": "ds_rede"}
        m = {f"{prefixo}{ano}": {"$gte": f.ano_ini, "$lte": f.ano_fim}}
        for chave, valores in (("regiao", f.regioes), ("uf", f.ufs), ("modalidade", f.modalidades), ("rede", f.redes)):
            if valores:
                m[mapa[chave]] = {"$in": list(valores)}
        return {"$match": m}

    def _agg(self, colecao: str, pipe: list) -> pd.DataFrame:
        return pd.DataFrame(list(self.db[colecao].aggregate(pipe)))

    @_cronometrar
    def indicadores(self, f: Filtros) -> pd.DataFrame:
        ult = {"$eq": ["$ano", f.ano_fim]}
        df = self._agg("agg_painel", [self._match(f), {"$group": {
            "_id": None, "qt_ing": {"$sum": "$qt_ing"},
            "qt_mat_ultimo_ano": {"$sum": {"$cond": [ult, "$qt_mat", 0]}},
            "qt_conc": {"$sum": "$qt_conc"}, "qt_desvinculado": {"$sum": "$qt_desvinculado"},
            "qt_ing_fem": {"$sum": "$qt_ing_fem"},
            "qt_mat_ead_ultimo_ano": {"$sum": {"$cond": [{"$and": [ult, {"$eq": ["$ds_modalidade_ensino", "EAD"]}]},
                                                          "$qt_mat", 0]}}}}, {"$project": {"_id": 0}}])
        return df

    @_cronometrar
    def serie(self, f: Filtros) -> pd.DataFrame:
        return self._agg("agg_painel", [
            self._match(f), {"$group": {"_id": {"ano": "$ano", "m": "$ds_modalidade_ensino"},
                                        "qt_ing": {"$sum": "$qt_ing"}, "qt_mat": {"$sum": "$qt_mat"}}},
            {"$project": {"_id": 0, "ano": "$_id.ano", "ds_modalidade_ensino": "$_id.m", "qt_ing": 1, "qt_mat": 1}},
            {"$sort": {"ano": 1, "ds_modalidade_ensino": 1}}])

    @_cronometrar
    def por_uf(self, f: Filtros) -> pd.DataFrame:
        g = Filtros(f.ano_fim, f.ano_fim, f.regioes, f.ufs, f.modalidades, f.redes)
        m = self._match(g)
        m["$match"]["populacao"] = {"$ne": None}
        return self._agg("agg_painel", [
            m, {"$group": {"_id": {"sg_uf": "$sg_uf", "no_regiao": "$no_regiao"}, "qt_mat": {"$sum": "$qt_mat"},
                           "populacao": {"$max": "$populacao"}}},
            {"$project": {"_id": 0, "sg_uf": "$_id.sg_uf", "no_regiao": "$_id.no_regiao", "qt_mat": 1, "populacao": 1}},
            {"$sort": {"sg_uf": 1}}])

    @_cronometrar
    def por_rede(self, f: Filtros) -> pd.DataFrame:
        return self._agg("agg_painel", [
            self._match(f), {"$group": {"_id": {"ano": "$ano", "r": "$ds_rede"}, "qt_ing": {"$sum": "$qt_ing"},
                                        "qt_mat": {"$sum": "$qt_mat"}}},
            {"$project": {"_id": 0, "ano": "$_id.ano", "ds_rede": "$_id.r", "qt_ing": 1, "qt_mat": 1}},
            {"$sort": {"ano": 1, "ds_rede": 1}}])

    @_cronometrar
    def perfil(self, f: Filtros) -> pd.DataFrame:
        return self._agg("agg_painel", [
            self._match(f), {"$group": {"_id": "$ano", **{c: {"$sum": f"${c}"} for c in (
                "qt_ing", "qt_ing_fem", "qt_ing_ppi", "qt_ing_25_mais", "qt_desvinculado", "qt_mat")}}},
            {"$project": {"_id": 0, "ano": "$_id", "qt_ing": 1, "qt_ing_fem": 1, "qt_ing_ppi": 1,
                          "qt_ing_25_mais": 1, "qt_desvinculado": 1, "qt_mat": 1}},
            {"$sort": {"ano": 1}}])

    @_cronometrar
    def top_municipios(self, f: Filtros, n: int = 10) -> pd.DataFrame:
        g = Filtros(f.ano_fim, f.ano_fim, f.regioes, f.ufs, f.modalidades, f.redes)
        m = self._match(g, ano="tempo.ano", mapa={"regiao": "local.regiao", "uf": "local.sg_uf",
                                                  "modalidade": "curso.modalidade", "rede": "ies.rede"})
        m["$match"].update({"ind.qt_mat": {"$exists": True}, "local.tipo": "Município"})
        return self._agg("fatos_cursos", [
            m, {"$group": {"_id": {"no_municipio": "$local.municipio", "sg_uf": "$local.sg_uf"},
                           "qt_mat": {"$sum": "$ind.qt_mat"}}},
            {"$project": {"_id": 0, "no_municipio": "$_id.no_municipio", "sg_uf": "$_id.sg_uf", "qt_mat": 1}},
            {"$sort": {"qt_mat": -1, "no_municipio": 1}}, {"$limit": n}])

    def anos(self) -> tuple[int, int]:
        r = list(self.db.agg_painel.aggregate([{"$group": {"_id": None, "a": {"$min": "$ano"}, "b": {"$max": "$ano"}}}]))
        return r[0]["a"], r[0]["b"]
