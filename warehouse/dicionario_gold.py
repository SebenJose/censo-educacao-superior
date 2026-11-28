"""Gera o dicionário da camada Gold (warehouse/dicionario_gold.md) a partir dos schemas reais.

Uso:  python -m warehouse.dicionario_gold
"""
from __future__ import annotations

import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))

TABELAS = {
    "fato_indicadores": "Fato principal. Grão: oferta de curso (curso × local × dimensão geográfica) × ano × indicador. "
                        "Particionada por ano.",
    "fato_enade": "Fato do ENADE. Grão: um inscrito em um ano de prova. Particionada por ano.",
    "dim_tempo": "Ano de referência do Censo/ENADE.",
    "dim_local": "Local de oferta: município (IBGE), UF e região; linhas especiais para EAD nível Brasil, exterior e não informado.",
    "dim_curso": "Curso de graduação (classificação CINE, grau, modalidade). Versionada: nova linha quando os atributos mudam (SCD 2); -1 = não casou com o Censo.",
    "dim_ies": "Instituição de ensino superior (categoria administrativa, rede, organização). Versionada (SCD 2); -1 = não casou com o Censo.",
    "dim_indicador": "Os 76 indicadores QT_* do INEP descritos por fluxo, tipo de perfil e categoria.",
    "ref_populacao_uf": "População residente por UF e ano (IBGE), para as taxas por 100 mil habitantes.",
    "agg_brasil_ano": "Agregado: ano × modalidade × rede (cursos, vagas, inscritos, ingressantes, matrículas, concluintes).",
    "agg_uf_ano": "Agregado: ano × UF com população e taxas por 100 mil hab., ranking e média móvel de 3 anos.",
    "agg_perfil_ingressantes": "Agregado: ano × rede × modalidade com a composição dos ingressantes.",
    "agg_area_ano": "Agregado: ano × área geral CINE × modalidade.",
    "agg_enade_resumo": "Agregado: ano × rede × modalidade × área com distribuição das notas do ENADE.",
    "agg_enade_curso": "Agregado: ano × curso com nota média, ausência e perfil (sexo, idade) do ENADE.",
    "agg_painel": "Agregado do painel: ano × UF × modalidade × rede (pequeno e completo; recebe os filtros do Streamlit).",
}
COLUNAS = {
    "id_oferta": "Identificador da linha tratada da Silver (oferta de curso × ano); dimensão degenerada",
    "quantidade": "Valor do indicador (pessoas, vagas ou inscrições). Aditiva entre locais/cursos/IES; para indicadores "
                  "de natureza 'estoque' (matrículas, situação) não se soma entre anos; categorias de perfis diferentes não se somam",
    "tipo_local": "Município | UF sem município | EAD – nível Brasil | Exterior | Não informado",
    "natureza": "estoque (fotografia do ano, semiaditiva no tempo) ou fluxo (aditiva no tempo)",
    "fl_perfil_exaustivo": "true se as categorias do perfil somam o total (sexo, turno, faixa etária, cor/raça)",
    "codigo": "Código do indicador (nome da coluna QT_* do INEP em minúsculas)",
    "fluxo": "Ingressantes, Matrículas, Concluintes, Situação do vínculo, Vagas ou Inscritos",
    "tipo_perfil": "Total, Sexo, Turno, Faixa etária, Cor/raça, Programa, Forma de ingresso, Escola de origem, ...",
    "categoria": "Categoria dentro do perfil (ex.: Feminino, 18 a 24, Parda)",
    "fl_pandemia": "Ano de pandemia (2020, 2021)", "fl_censo_demografico": "Ano de Censo Demográfico (2010, 2022)",
    "fl_ano_enade": "Ano com microdados do ENADE no projeto", "dt_inicio_ano": "Data de 1º de janeiro do ano",
    "quadrienio": "Agrupamento de 4 anos (2009–2012, …)", "ano_inicio": "Primeiro ano em que a versão aparece",
    "ano_fim": "Último ano em que a versão aparece", "fl_municipio_ibge": "Município existe na tabela do IBGE",
    "nt_ger": "Nota geral do ENADE (0–100); não aditiva", "nt_fg": "Nota de formação geral (0–100); não aditiva",
    "nt_ce": "Nota do componente específico (0–100); não aditiva", "fl_presente": "Inscrito presente (TP_PRES = 555)",
    "fl_nota_valida": "Presente, prova válida e nota geral informada", "origem": "censo, estimativa ou interpolação linear",
    "populacao": "População residente (pessoas)", "rank_tx_mat": "Posição da UF no ano pela taxa de matrículas",
    "ano": "Ano de referência; coluna de partição (redundante com sk_tempo, permite partition pruning)",
    "tx_mat_100mil_mm3": "Média móvel de 3 anos da taxa de matrículas por 100 mil hab.",
}
PREFIXOS = [("sk_", "Chave substituta"), ("co_", "Código"), ("no_", "Nome"), ("ds_", "Descrição decodificada"),
            ("tp_", "Código de tipo (INEP)"), ("qt_", "Quantidade"), ("tx_", "Taxa por 100 mil habitantes"),
            ("pct_", "Proporção"), ("n_", "Contagem"), ("in_", "Indicador 0/1"), ("nt_", "Nota"), ("sg_", "Sigla")]


def descrever(c: str) -> str:
    if c in COLUNAS:
        return COLUNAS[c]
    for p, d in PREFIXOS:
        if c.startswith(p):
            return f"{d}: {c[len(p):].replace('_', ' ')}"
    return c.replace("_", " ")


def main() -> int:
    from spark import comum as K
    spark = K.sessao("dicionario-gold")
    linhas = ["# Dicionário da camada Gold", "",
              "Gerado por `python -m warehouse.dicionario_gold` a partir dos schemas gravados no data lake.",
              "Diagrama: `warehouse/modelo_dimensional.png` (fonte Mermaid em `modelo_dimensional.mmd`).", ""]
    for t, desc in TABELAS.items():
        if not K.existe(f"{K.GOLD}/{t}"):
            continue
        df = spark.read.parquet(f"{K.GOLD}/{t}")
        linhas += [f"## `{t}`", "", desc, "", "| Coluna | Tipo | Descrição |", "|---|---|---|"]
        for f in df.schema.fields:
            if f.name == "nk":
                continue
            papel = " (PK)" if f.name.startswith("sk_") and t.startswith("dim_") and f.name == f"sk_{t[4:]}" else \
                (" (FK)" if f.name.startswith("sk_") and t.startswith("fato") else "")
            linhas.append(f"| `{f.name}`{papel} | {f.dataType.simpleString()} | {descrever(f.name)} |")
        linhas.append("")
    destino = RAIZ / "warehouse" / "dicionario_gold.md"
    destino.write_text("\n".join(linhas), encoding="utf-8")
    print(f"gerado {destino}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
