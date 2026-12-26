"""Roda as transformações dos jobs no próprio computador, sem AWS, e confere o resultado.

Uso: python rodar_local.py CAMINHO_DA_PASTA_BRONZE
"""
import sys
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

AQUI = Path(__file__).parent
sys.path.insert(0, str(AQUI / "jobs"))

import etl_estoques
import etl_redes_sociais
import etl_vendas

BASES = {
    "vendas": (etl_vendas, "id_venda"),
    "estoques": (etl_estoques, "id_estoque"),
    "redes_sociais": (etl_redes_sociais, "id_social"),
}


def conferir(nome, bronze, silver, chave):
    linhas = silver.count()
    nulos = silver.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in silver.columns])
    nulos = {c: n for c, n in nulos.first().asDict().items() if n}

    assert linhas == bronze.count(), f"{nome}: a silver tem {linhas} linhas, diferente da bronze"
    assert silver.select(chave).distinct().count() == linhas, f"{nome}: {chave} repetido"
    assert not nulos, f"{nome}: valores nulos em {nulos}"
    print(f"{nome}: {linhas} linhas, {chave} único, sem nulos")


def main():
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    pasta_bronze = Path(sys.argv[1])
    saida = AQUI / "saida" / "silver"
    saida.mkdir(parents=True, exist_ok=True)

    spark = SparkSession.builder.master("local[*]").appName("zoop").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    for nome, (job, chave) in BASES.items():
        bronze = spark.read.parquet(str(pasta_bronze / f"{nome}_zoop_bronze.parquet"))
        silver = job.transformar(bronze)
        conferir(nome, bronze, silver, chave)
        silver.toPandas().to_parquet(saida / f"{job.TABELA_SILVER}.parquet", index=False)

    spark.stop()


if __name__ == "__main__":
    main()
