"""Exporta da Gold o que vai para a camada de serviço (Supabase e MongoDB Atlas).

Mesmo conteúdo para os dois bancos:
  * dimensões completas (dim_tempo, dim_local, dim_curso, dim_ies, dim_indicador) e ref_populacao_uf;
  * recorte das fatos (fato_indicadores_recorte, fato_enade_recorte — regra em reports/recorte_servico.json);
  * agregados completos (agg_*), usados pelo painel.

Saída: data/servico/<tabela>.parquet (um arquivo por tabela). Os contêineres do cluster montam a
raiz do repositório em /workspace, então o Spark grava direto nessa pasta.

Uso:  python -m warehouse.exportar_servico
"""
from __future__ import annotations

import shutil
import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from spark import comum as K  # noqa: E402

DIMENSOES = ["dim_tempo", "dim_local", "dim_curso", "dim_ies", "dim_indicador", "ref_populacao_uf"]
FATOS = {"fato_indicadores": "fato_indicadores_recorte", "fato_enade": "fato_enade_recorte"}
AGREGADOS = ["agg_brasil_ano", "agg_uf_ano", "agg_perfil_ingressantes", "agg_area_ano", "agg_enade_resumo",
             "agg_enade_curso", "agg_painel"]


def preparar(df, nome):
    if "nk" in df.columns:
        df = df.drop("nk")
    if nome == "agg_enade_resumo":  # array de quantis → colunas (portável para SQL e documentos)
        for i, q in enumerate(("p10", "p25", "p50", "p75", "p90")):
            df = df.withColumn(f"nt_ger_{q}", F.col("nt_ger_quantis")[i])
        df = df.drop("nt_ger_quantis")
    return df


def main() -> int:
    spark = K.sessao("exportar-servico")
    destino = K.SERVICO_LOCAL
    destino.mkdir(parents=True, exist_ok=True)
    for nome_saida, origem in [*[(d, d) for d in DIMENSOES], *FATOS.items(), *[(a, a) for a in AGREGADOS]]:
        df = preparar(spark.read.parquet(f"{K.GOLD}/{origem}"), nome_saida)
        tmp = destino / f"_{nome_saida}"
        df.coalesce(1).write.mode("overwrite").parquet(f"file://{tmp}")
        parte = next(tmp.glob("part-*.parquet"))
        shutil.move(str(parte), destino / f"{nome_saida}.parquet")
        shutil.rmtree(tmp)
        print(f"  {nome_saida}: {df.count():,} linhas")
    shutil.copy(K.REPORTS / "recorte_servico.json", destino / "recorte_servico.json") \
        if (K.REPORTS / "recorte_servico.json").exists() else None
    malha = K.RAIZ / "data" / "bronze" / "raw" / "ibge" / "malha_uf.geojson"
    if malha.exists():  # o painel precisa da malha das UFs para o mapa coroplético
        (K.RAIZ / "app" / "assets").mkdir(parents=True, exist_ok=True)
        shutil.copy(malha, K.RAIZ / "app" / "assets" / "malha_uf.geojson")
    print(f"exportado para {destino}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
