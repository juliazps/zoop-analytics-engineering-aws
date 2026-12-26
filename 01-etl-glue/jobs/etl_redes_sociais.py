"""Job do AWS Glue: redes sociais, da camada Bronze para a Silver.

Parâmetros do job: --JOB_NAME (automático) e --BUCKET (nome do bucket S3).
"""
import sys

from pyspark.sql import DataFrame, functions as F

BANCO = "db_zoop"
TABELA_BRONZE = "redes_sociais_zoop_bronze_parquet"
TABELA_SILVER = "tb_redes_sociais_silver"
PASTA_SILVER = "silver/redes_sociais/"

# O comentário termina com a nota, por exemplo: "... #Cafeteira Nota 4"
NOTA = r"\s*Nota ([1-5])\s*$"


def transformar(bronze: DataFrame) -> DataFrame:
    # Comentário sem nota vira nulo, e não texto vazio.
    nota = F.when(
        F.col("Comentario").rlike(NOTA),
        F.regexp_extract("Comentario", NOTA, 1).cast("int"),
    )

    return bronze.select(
        F.col("ID_social").cast("long").alias("id_social"),
        F.to_date("Data").alias("data"),
        F.col("Influencia_autor").cast("int").alias("influencia_autor"),
        F.col("Plataforma").alias("plataforma"),
        F.col("Nome_produto").alias("produto"),
        F.col("Categoria_produto").alias("categoria_produto"),
        nota.alias("avaliacao"),
        F.regexp_replace("Comentario", NOTA, "").alias("comentario"),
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
