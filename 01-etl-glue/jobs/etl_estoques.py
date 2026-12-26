"""Job do AWS Glue: estoques, da camada Bronze para a Silver.

Parâmetros do job: --JOB_NAME (automático) e --BUCKET (nome do bucket S3).
"""
import sys

from pyspark.sql import DataFrame, functions as F

BANCO = "db_zoop"
TABELA_BRONZE = "estoques_zoop_bronze_parquet"
TABELA_SILVER = "tb_estoque_silver"
PASTA_SILVER = "silver/estoques/"


def transformar(bronze: DataFrame) -> DataFrame:
    data = F.to_date("Data", "yyyy/MM/dd")

    return bronze.select(
        F.col("ID_estoque").cast("long").alias("id_estoque"),
        F.col("ID_produto").cast("long").alias("id_produto"),
        # O nome precisa ficar igual ao da tabela de vendas.
        F.regexp_replace("Produto", "_", " ").alias("produto"),
        F.col("Categoria_produto").alias("categoria_produto"),
        data.alias("data"),
        # Data e hora juntas: converter só a hora usaria a data em que o job rodou.
        F.to_timestamp(F.concat_ws(" ", data, "Horario")).alias("horario"),
        F.col("Quantidade_em_estoque").cast("int").alias("quantidade_em_estoque"),
        F.col("Quantidade_novos_produtos").cast("int").alias("quantidade_novos_produtos"),
        F.col("Quantidade_vendida").cast("int").alias("quantidade_vendida"),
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
