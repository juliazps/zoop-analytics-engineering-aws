"""Roda o pipeline inteiro no próprio computador, da Bronze à Gold, sem AWS.

Uso: python rodar_local.py CAMINHO_DA_PASTA_BRONZE
"""
import sys
from pathlib import Path

from pyspark.sql import SparkSession

AQUI = Path(__file__).parent
ETAPA_1 = AQUI.parent / "01-etl-glue"
sys.path[:0] = [str(AQUI / "jobs"), str(ETAPA_1 / "jobs")]

import etl_estoques
import etl_redes_sociais
import etl_vendas
import gold_avaliacao_e_vendas
import gold_cobertura_de_estoque
import gold_top_produtos_por_regiao

JOBS_SILVER = {
    "vendas": etl_vendas,
    "estoques": etl_estoques,
    "redes_sociais": etl_redes_sociais,
}
JOBS_GOLD = [
    gold_top_produtos_por_regiao,
    gold_cobertura_de_estoque,
    gold_avaliacao_e_vendas,
]


def main():
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    pasta_bronze = Path(sys.argv[1])
    saida = AQUI / "saida" / "gold"
    saida.mkdir(parents=True, exist_ok=True)

    spark = SparkSession.builder.master("local[*]").appName("zoop").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    silver = {}
    for base, job in JOBS_SILVER.items():
        bronze = spark.read.parquet(str(pasta_bronze / f"{base}_zoop_bronze.parquet"))
        silver[job.TABELA_SILVER] = job.transformar(bronze).cache()

    for job in JOBS_GOLD:
        gold = job.transformar(*[silver[tabela] for tabela in job.TABELAS_SILVER]).cache()
        job.conferir(gold)
        gold.toPandas().to_parquet(saida / f"{job.TABELA_GOLD}.parquet", index=False)
        print(f"{job.TABELA_GOLD}: {gold.count()} linhas")

    spark.stop()


if __name__ == "__main__":
    main()
