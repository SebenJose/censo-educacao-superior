"""Gera dados brutos sintéticos no layout do INEP/IBGE para testar o pipeline sem internet.

Cria em <raiz>/data/bronze/raw/ os mesmos arquivos que src/coleta.py baixaria:
  censo/microdados_censo_da_educacao_superior_<ano>.zip   (CSV latin-1, ';', layout de cursos e IES)
  enade/microdados_enade_<ano>*.zip                       (arq1, arq3, arq5, arq6)
  ibge/sidra_*.json, municipios.json, malha_uf.geojson

Os dados incluem de propósito os problemas tratados no log de limpeza: sequenciais, duplicados
exatos e de chave, as 4 dimensões geográficas, categorias 6/8/9 em 2009, rede vazia em 2013,
marcador '.', CO_CINE_ROTULO com aspas, área ausente, sigla de UF divergente, município fora do
IBGE, notas com vírgula e fora do domínio, sexo e idade inválidos.

Uso:  python -m tests.sintetico <raiz> [linhas_por_ano]
"""
from __future__ import annotations

import io
import json
import random
import sys
import zipfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import config as C  # noqa: E402
import limpeza as L1  # noqa: E402

ANOS_CENSO = [2009, 2010, 2013, 2019, 2022, 2023]
ANOS_ENADE = [2019, 2023]
AREAS = [("01", "Educação", "011", "Educação"), ("02", "Artes e humanidades", "021", "Artes"),
         ("04", "Negócios, administração e direito", "042", "Direito"),
         ("06", "Computação e Tecnologias da Informação e Comunicação (TIC)", "061", "Computação e TIC"),
         ("09", "Saúde e bem-estar", "091", "Saúde")]
CURSOS = ["Pedagogia", "Direito", "Ciência da Computação", "Enfermagem", "Administração", "Letras"]


def municipios() -> dict[int, list[tuple[int, str, bool]]]:
    out = {}
    for uf, (sg, nome, _reg) in C.UFS.items():
        out[uf] = [(uf * 100000 + 10 * k + 1, f"{'Capital' if k == 0 else 'Cidade'} {k} {sg}", k == 0)
                   for k in range(4)]
    return out


MUN = municipios()


def linhas_censo(ano: int, n: int, rnd: random.Random) -> tuple[list[str], list[dict]]:
    cols = list(dict.fromkeys(L1.COLS_ID + ["NO_UF", "NO_REGIAO"] + L1.COLS_QT))
    if ano == 2009:
        cols.remove("IN_GRATUITO")          # mudança de layout: variável não coletada em 2009
    if ano >= 2022:
        cols.append("QT_MAT_NOVA_COLUNA")   # coluna que só existe nos anos recentes
    linhas = []
    for i in range(n):
        co_curso = 1000 + i % (n // 2)      # mesmo curso aparece em vários municípios (EAD)
        ead = co_curso % 3 == 0
        uf = rnd.choice(list(C.UFS))
        mun, nome_mun, cap = rnd.choice(MUN[uf])
        dim = 2 if ead else 1
        if ead and i % 25 == 0:
            dim = 3
        if ead and i % 97 == 0:
            dim = 4
        co_ies = 100 + co_curso % 60
        cat = [1, 2, 3, 4, 5, 7, 4, 5][co_ies % 8]          # categoria é atributo da IES
        if ano == 2009 and cat in (4, 5):
            cat = 6 if cat == 4 else (8 if co_ies % 2 else 9)
        rede = 1 if cat in (1, 2, 3, 7) else 2
        area = AREAS[co_curso % len(AREAS)]
        mat = int(rnd.lognormvariate(4, 1.2)) if dim != 3 else 0
        if i % 400 == 7:
            mat = 50_000                    # outlier
        ing = rnd.randint(0, max(1, mat // 3))
        fem = rnd.randint(0, ing)
        conc = rnd.randint(0, max(1, mat // 5))
        r = {c: "" for c in cols}
        r.update({
            "NU_ANO_CENSO": ano, "CO_REGIAO": {"Norte": 1, "Nordeste": 2, "Sudeste": 3, "Sul": 4,
                                               "Centro-Oeste": 5}[C.UFS[uf][2]],
            "CO_UF": uf, "SG_UF": C.UFS[uf][0], "NO_UF": C.UFS[uf][1], "NO_REGIAO": C.UFS[uf][2],
            "CO_MUNICIPIO": mun, "NO_MUNICIPIO": nome_mun, "IN_CAPITAL": int(cap), "TP_DIMENSAO": dim,
            "TP_ORGANIZACAO_ACADEMICA": 1 + co_ies % 5, "TP_REDE": rede, "TP_CATEGORIA_ADMINISTRATIVA": cat,
            "CO_IES": co_ies, "NO_CURSO": CURSOS[co_curso % len(CURSOS)], "CO_CURSO": co_curso,
            "NO_CINE_ROTULO": area[3], "CO_CINE_ROTULO": f'"{area[2]}A01"' if i % 3 == 0 else f"{area[2]}A01",
            "CO_CINE_AREA_GERAL": area[0], "NO_CINE_AREA_GERAL": area[1],
            "CO_CINE_AREA_ESPECIFICA": area[2], "NO_CINE_AREA_ESPECIFICA": area[3],
            "TP_GRAU_ACADEMICO": 1 + co_curso % 4, "TP_MODALIDADE_ENSINO": 2 if ead else 1,
            "TP_NIVEL_ACADEMICO": 2 if i % 150 == 3 else 1,
            "QT_CURSO": 1, "QT_ING": ing, "QT_ING_FEM": fem, "QT_ING_MASC": ing - fem, "QT_MAT": mat,
            "QT_CONC": conc,
        })
        if "IN_GRATUITO" in r:
            r["IN_GRATUITO"] = int(rede == 1)
        if dim in (1, 3):
            r["QT_VG_TOTAL"] = rnd.randint(20, 300)
            r["QT_INSCRITO_TOTAL"] = rnd.randint(0, 2000)
        for x, tot in (("ING", ing), ("MAT", mat), ("CONC", conc)):
            f = rnd.randint(0, tot)
            r[f"QT_{x}_FEM"], r[f"QT_{x}_MASC"] = f, tot - f
            d = rnd.randint(0, tot)
            r[f"QT_{x}_DIURNO"], r[f"QT_{x}_NOTURNO"] = d, tot - d
            resto = tot
            for fx in L1.FAIXAS[:-1]:
                v = rnd.randint(0, resto)
                r[f"QT_{x}_{fx}"] = v
                resto -= v
            r[f"QT_{x}_{L1.FAIXAS[-1]}"] = resto
            resto = tot
            for cor in L1.CORES[:-1]:
                v = rnd.randint(0, resto)
                r[f"QT_{x}_{cor}"] = v
                resto -= v
            r[f"QT_{x}_{L1.CORES[-1]}"] = resto
        r.update({"QT_ING_ENEM": rnd.randint(0, ing), "QT_ING_VESTIBULAR": rnd.randint(0, ing),
                  "QT_ING_FIES": rnd.randint(0, ing) if rede == 2 else 0,
                  "QT_ING_PROUNII": rnd.randint(0, 3) if rede == 2 else 0,
                  "QT_ING_PROUNIP": rnd.randint(0, 2) if rede == 2 else 0,
                  "QT_MAT_FIES": rnd.randint(0, mat) if rede == 2 else 0, "QT_MAT_PROUNII": rnd.randint(0, 5),
                  "QT_MAT_PROUNIP": rnd.randint(0, 5), "QT_ING_RESERVA_VAGA": rnd.randint(0, 5) if rede == 1 else 0,
                  "QT_MAT_RESERVA_VAGA": rnd.randint(0, 9), "QT_MAT_DEFICIENTE": rnd.randint(0, 2),
                  "QT_ING_PROCESCPUBLICA": 0 if ano == 2009 else rnd.randint(0, ing),
                  "QT_ING_PROCESCPRIVADA": 0 if ano == 2009 else rnd.randint(0, ing),
                  "QT_SIT_TRANCADA": rnd.randint(0, 9), "QT_SIT_DESVINCULADO": rnd.randint(0, max(1, mat // 6)),
                  "QT_SIT_TRANSFERIDO": rnd.randint(0, 3), "QT_SIT_FALECIDO": rnd.randint(0, 1)})
        if "QT_MAT_NOVA_COLUNA" in r:
            r["QT_MAT_NOVA_COLUNA"] = 1
        # ---- problemas de qualidade
        if dim == 3:   # EAD nível Brasil: sem município/UF e sem alunos
            for c in ("CO_MUNICIPIO", "NO_MUNICIPIO", "CO_UF", "SG_UF", "NO_UF", "IN_CAPITAL"):
                r[c] = ""
            for c in cols:
                if c.startswith("QT_") and c not in ("QT_VG_TOTAL", "QT_INSCRITO_TOTAL", "QT_CURSO"):
                    r[c] = "."
        if dim == 4:
            for c in ("CO_MUNICIPIO", "NO_MUNICIPIO", "CO_UF", "SG_UF", "NO_UF"):
                r[c] = ""
        if ano == 2013:
            r["TP_REDE"] = ""
        if co_curso % 61 == 5:                          # área ausente (atributo do curso inteiro)
            r["CO_CINE_AREA_GERAL"] = r["NO_CINE_AREA_GERAL"] = ""
        if i % 71 == 9 and r["SG_UF"]:
            r["SG_UF"] = "XX"
        if i % 83 == 11 and dim in (1, 2):
            r["CO_MUNICIPIO"] = uf * 100000 + 99999   # município que não existe no IBGE
        if i % 89 == 13 and dim != 3:
            r["QT_ING_FEM"] = int(r["QT_ING_FEM"]) + 1  # inconsistência de soma
        if i % 101 == 17 and dim in (1, 2):
            r["QT_MAT"] = ""                            # ausente
        if i % 113 == 19:
            r["QT_MAT_18_24"] = "abc"                   # falha de conversão
        linhas.append(r)
        if i % 120 == 1:
            linhas.append(dict(r))                      # duplicado exato
        if i % 130 == 2:
            r2 = dict(r)
            r2["QT_CONC"] = int(r2["QT_CONC"]) + 1 if str(r2["QT_CONC"]).isdigit() else 1  # duplicado de chave
            linhas.append(r2)
    return cols, linhas


def csv_bytes(cols, linhas) -> bytes:
    out = io.StringIO()
    out.write(";".join(cols) + "\r\n")
    for r in linhas:
        out.write(";".join(str(r.get(c, "")) for c in cols) + "\r\n")
    return out.getvalue().encode("latin-1")


def zip_censo(destino: Path, ano: int, n: int, rnd):
    cols, linhas = linhas_censo(ano, n, rnd)
    ies_cols = ["NU_ANO_CENSO", "CO_IES", "NO_IES", "TP_CATEGORIA_ADMINISTRATIVA", "QT_DOC_TOTAL"]
    ies = [{"NU_ANO_CENSO": ano, "CO_IES": 100 + k, "NO_IES": f"Instituição {k} - São João", "TP_CATEGORIA_ADMINISTRATIVA": 1,
            "QT_DOC_TOTAL": 50} for k in range(60)]
    pasta = f"Microdados do Censo da Educação Superior {ano}"
    with zipfile.ZipFile(destino, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(f"{pasta}/dados/MICRODADOS_CADASTRO_CURSOS_{ano}.CSV", csv_bytes(cols, linhas))
        zf.writestr(f"{pasta}/dados/MICRODADOS_ED_SUP_IES_{ano}.CSV", csv_bytes(ies_cols, ies))
        zf.writestr(f"{pasta}/leia-me/leia-me.txt", "teste")
    return [r for r in linhas]


def zip_enade(destino: Path, ano: int, cursos_ano: list[int], rnd):
    n = 3000
    est = [rnd.choice(cursos_ano) if k % 40 else 999_999 for k in range(n)]   # alguns cursos fora do Censo
    arq1 = ["NU_ANO;CO_IES;CO_CATEGAD;CO_ORGACAD;CO_GRUPO;CO_CURSO;CO_MODALIDADE;CO_MUNIC_CURSO;CO_UF_CURSO;CO_REGIAO_CURSO"]
    for c in est:
        uf = list(C.UFS)[c % 27]
        arq1.append(f"{ano};{100 + c % 60};1;10028;{c % 7 + 1};{c};{0 if c % 3 == 0 else 1};{MUN[uf][1][0]};{uf};"
                    f"{str(uf)[0]}")
    arq3 = ["NU_ANO;CO_CURSO;TP_PRES;TP_PR_GER;NT_GER;NT_FG;NT_CE"]
    for k, c in enumerate(est):
        pres = 555 if k % 9 else rnd.choice([222, 334, 888])
        prger = 555 if pres == 555 and k % 31 else (556 if pres == 555 else "")
        if pres == 555 and prger == 555:
            nt = f"{rnd.uniform(10, 90):.1f}".replace(".", ",")
            if k % 211 == 3:
                nt = "105,0"
            fg, ce = nt, f"{rnd.uniform(5, 95):.1f}".replace(".", ",")
        else:
            nt = fg = ce = "."
        arq3.append(f"{ano};{c};{pres};{prger};{nt};{fg};{ce}")
    rnd.shuffle(arq3[1:])
    arq5 = ["NU_ANO;CO_CURSO;TP_SEXO"] + [f"{ano};{c};{rnd.choice('MFFM') if k % 53 else 'N'}" for k, c in enumerate(est)]
    arq6 = ["NU_ANO;CO_CURSO;NU_IDADE"] + [f"{ano};{c};{rnd.randint(19, 45) if k % 61 else 7}" for k, c in enumerate(est)]
    with zipfile.ZipFile(destino, "w", zipfile.ZIP_DEFLATED) as zf:
        for nome, conteudo in (("arq1", arq1), ("arq3", arq3), ("arq5", arq5), ("arq6", arq6)):
            zf.writestr(f"microdados_enade_{ano}/DADOS/microdados{ano}_{nome}.txt",
                        "\r\n".join(conteudo).encode("latin-1"))


def sidra(tabela: str, anos: list[int], rnd) -> list[dict]:
    cab = {"NC": "Nível Territorial (Código)", "NN": "Nível Territorial", "MC": "Unidade de Medida (Código)",
           "MN": "Unidade de Medida", "V": "Valor", "D1C": "Unidade da Federação (Código)",
           "D1N": "Unidade da Federação", "D2C": "Variável (Código)", "D2N": "Variável",
           "D3C": "Ano (Código)", "D3N": "Ano"}
    out = [cab]
    for uf in C.UFS:
        base = 500_000 + uf * 97_000
        for a in anos:
            out.append({"NC": "3", "NN": "Unidade da Federação", "MC": "45", "MN": "Pessoas",
                        "V": str(int(base * (1 + 0.009 * (a - 2000)) + (7 if tabela != "est" else 0))),
                        "D1C": str(uf), "D1N": C.UFS[uf][1], "D2C": "9324", "D2N": "População",
                        "D3C": str(a), "D3N": str(a)})
    if tabela == "est":
        out.append({**out[1], "V": "...", "D3C": "2006", "D3N": "2006"})
    return out


def ibge(raiz: Path, rnd):
    d = raiz / "data" / "bronze" / "raw" / "ibge"
    d.mkdir(parents=True, exist_ok=True)
    anos_est = [a for a in range(2001, 2022) if a not in (2007, 2010)] + [2024, 2025]
    (d / "sidra_6579_estimativas.json").write_text(json.dumps(sidra("est", anos_est, rnd), ensure_ascii=False))
    (d / "sidra_4709_censo2022.json").write_text(json.dumps(sidra("c22", [2022], rnd), ensure_ascii=False))
    (d / "sidra_1378_censo2010.json").write_text(json.dumps(sidra("c10", [2010], rnd), ensure_ascii=False))
    reg_id = {"Norte": 1, "Nordeste": 2, "Sudeste": 3, "Sul": 4, "Centro-Oeste": 5}
    mun = []
    for uf, lista in MUN.items():
        sg, nome, reg = C.UFS[uf]
        UF = {"id": uf, "sigla": sg, "nome": nome, "regiao": {"id": reg_id[reg], "sigla": reg[:2], "nome": reg}}
        for k, (cod, nm, _cap) in enumerate(lista):
            item = {"id": cod, "nome": nm,
                    "microrregiao": {"id": 1, "nome": "m", "mesorregiao": {"id": 1, "nome": "x", "UF": UF}},
                    "regiao-imediata": {"id": 2, "nome": "i", "regiao-intermediaria": {"id": 3, "nome": "j", "UF": UF}}}
            if k == 3:
                item["microrregiao"] = None          # município novo: UF só via região imediata
            mun.append(item)
    (d / "municipios.json").write_text(json.dumps(mun, ensure_ascii=False))
    feats = [{"type": "Feature", "properties": {"codarea": str(uf)},
              "geometry": {"type": "Polygon", "coordinates": [[[-50 + i, -20], [-49 + i, -20], [-49 + i, -19], [-50 + i, -20]]]}}
             for i, uf in enumerate(C.UFS)]
    (d / "malha_uf.geojson").write_text(json.dumps({"type": "FeatureCollection", "features": feats}))


def gerar(raiz: Path, n: int = 3000) -> None:
    rnd = random.Random(42)
    (raiz / "data/bronze/raw/censo").mkdir(parents=True, exist_ok=True)
    (raiz / "data/bronze/raw/enade").mkdir(parents=True, exist_ok=True)
    cursos_por_ano = {}
    for ano in ANOS_CENSO:
        linhas = zip_censo(raiz / "data/bronze/raw/censo" / Path(C.URL_CENSO.format(ano=ano)).name, ano, n, rnd)
        cursos_por_ano[ano] = sorted({r["CO_CURSO"] for r in linhas})
    for ano in ANOS_ENADE:
        zip_enade(raiz / "data/bronze/raw/enade" / Path(C.URL_ENADE[ano]).name, ano, cursos_por_ano[ano], rnd)
    ibge(raiz, rnd)
    print(f"dados sintéticos em {raiz / 'data/bronze/raw'}")


if __name__ == "__main__":
    gerar(Path(sys.argv[1]), int(sys.argv[2]) if len(sys.argv) > 2 else 3000)
