"""Job do AWS Glue: vendas, da camada Bronze para a Silver.

Parâmetros do job: --JOB_NAME (automático) e --BUCKET (nome do bucket S3).
"""
import sys
from itertools import chain

from pyspark.sql import DataFrame, functions as F

BANCO = "db_zoop"
TABELA_BRONZE = "vendas_zoop_bronze_parquet"
TABELA_SILVER = "tb_vendas_silver"
PASTA_SILVER = "silver/vendas/"

SIGLAS_UF = {
    "Acre": "AC", "Alagoas": "AL", "Amapá": "AP", "Amazonas": "AM", "Bahia": "BA",
    "Ceará": "CE", "Distrito Federal": "DF", "Espírito Santo": "ES", "Goiás": "GO",
    "Maranhão": "MA", "Mato Grosso": "MT", "Mato Grosso do Sul": "MS",
    "Minas Gerais": "MG", "Pará": "PA", "Paraíba": "PB", "Paraná": "PR",
    "Pernambuco": "PE", "Piauí": "PI", "Rio de Janeiro": "RJ",
    "Rio Grande do Norte": "RN", "Rio Grande do Sul": "RS", "Rondônia": "RO",
    "Roraima": "RR", "Santa Catarina": "SC", "São Paulo": "SP", "Sergipe": "SE",
    "Tocantins": "TO",
}


def transformar(bronze: DataFrame) -> DataFrame:
    # Mapa nativo do Spark em vez de UDF: evita mandar cada linha para o Python.
    siglas = F.create_map(*[F.lit(v) for v in chain(*SIGLAS_UF.items())])

    # A categoria que falta vem das outras vendas do mesmo produto.
    categorias = (
        bronze.where(F.col("Categoria_produto").isNotNull())
        .groupBy("ID_produto")
        .agg(F.first("Categoria_produto").alias("categoria_conhecida"))
    )

    data = F.make_date("Ano", "Mês", "Dia")

    return bronze.join(F.broadcast(categorias), "ID_produto", "left").select(
        F.col("ID_venda").cast("long").alias("id_venda"),
        data.alias("data"),
        # Data e hora juntas: converter só a hora usaria a data em que o job rodou.
        F.to_timestamp(F.concat_ws(" ", data, "Horario")).alias("horario"),
        F.col("Canal_venda").alias("canal_venda"),
        F.col("Origem_venda").alias("origem_venda"),
        F.col("ID_produto").cast("long").alias("id_produto"),
        F.col("Produto").alias("produto"),
        F.coalesce("Categoria_produto", "categoria_conhecida").alias("categoria_produto"),
        F.col("Preco_unitario").cast("double").alias("preco_unitario"),
        F.col("Quantidade").cast("int").alias("quantidade"),
        F.col("Metodo_pagamento").alias("metodo_pagamento"),
        F.col("ID_cliente").cast("long").alias("id_cliente"),
        F.col("Nome_cliente").alias("nome_cliente"),
        F.col("Genero_cliente").alias("genero_cliente"),
        F.col("Idade_cliente").cast("int").alias("idade_cliente"),
        F.col("Cidade_cliente").alias("cidade_cliente"),
        siglas[F.col("UF_cliente")].alias("uf_cliente"),
        F.col("Regiao_cliente").alias("regiao_cliente"),
        F.col("Avaliacao").cast("int").alias("avaliacao"),
    )


def main():
    # Importado aqui para a função transformar também rodar fora do Glue.
    from awsglue.context import GlueContext
    from awsglue.dynamicframe import DynamicFrame
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET"])
    glue = GlueContext(SparkContext.getOrCreate())
    job = Job(glue)
    job.init(args["JOB_NAME"], args)

    bronze = glue.create_dynamic_frame.from_catalog(
        database=BANCO, table_name=TABELA_BRONZE
    ).toDF()
    silver = transformar(bronze)

    # O sink só acrescenta arquivos. Sem limpar antes, rodar de novo duplicaria a tabela.
    destino = f"s3://{args['BUCKET']}/{PASTA_SILVER}"
    glue.purge_s3_path(destino, {"retentionPeriod": 0})

    sink = glue.getSink(
        path=destino,
        connection_type="s3",
        updateBehavior="UPDATE_IN_DATABASE",
        partitionKeys=[],
        enableUpdateCatalog=True,
        transformation_ctx="sink",
    )
    sink.setCatalogInfo(catalogDatabase=BANCO, catalogTableName=TABELA_SILVER)
    sink.setFormat("glueparquet", compression="snappy")
    sink.writeFrame(DynamicFrame.fromDF(silver, glue, "silver"))
    job.commit()


if __name__ == "__main__":
    main()
