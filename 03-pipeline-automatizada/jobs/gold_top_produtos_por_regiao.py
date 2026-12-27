"""Job do AWS Glue: os 10 produtos mais vendidos em cada região.

Parâmetros do job: --JOB_NAME (automático) e --BUCKET (nome do bucket S3).
"""
import sys

from pyspark.sql import DataFrame, Window, functions as F

BANCO = "db_zoop"
TABELAS_SILVER = ["tb_vendas_silver"]
TABELA_GOLD = "tb_top_10_produtos_por_regiao_gold"
PASTA_GOLD = "gold/top_10_produtos_por_regiao/"


def transformar(vendas: DataFrame) -> DataFrame:
    por_regiao = Window.partitionBy("regiao_cliente").orderBy(F.desc("unidades"))

    return (
        vendas.groupBy("regiao_cliente", "produto")
        .agg(
            F.sum("quantidade").alias("unidades"),
            F.sum(F.col("preco_unitario") * F.col("quantidade")).alias("receita"),
        )
        # rank dá a mesma posição aos empates, então uma região pode ter mais de 10 linhas.
        .withColumn("posicao", F.rank().over(por_regiao))
        .where(F.col("posicao") <= 10)
        .select("regiao_cliente", "posicao", "produto", "unidades", "receita")
    )


def conferir(gold: DataFrame) -> None:
    """Interrompe o job antes de gravar se o resultado estiver errado."""
    regioes = gold.groupBy("regiao_cliente").count().collect()
    if len(regioes) != 5:
        raise ValueError(f"Esperava 5 regiões, mas vieram {len(regioes)}")
    if any(r["count"] < 10 for r in regioes):
        raise ValueError("Há região com menos de 10 produtos")

def main():
    # Importado aqui para as funções acima também rodarem fora do Glue.
    from awsglue.context import GlueContext
    from awsglue.dynamicframe import DynamicFrame
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET"])
    glue = GlueContext(SparkContext.getOrCreate())
    job = Job(glue)
    job.init(args["JOB_NAME"], args)

    entradas = [
        glue.create_dynamic_frame.from_catalog(database=BANCO, table_name=tabela).toDF()
        for tabela in TABELAS_SILVER
    ]
    gold = transformar(*entradas).cache()
    conferir(gold)

    # O sink só acrescenta arquivos. Sem limpar antes, rodar de novo duplicaria a tabela.
    destino = f"s3://{args['BUCKET']}/{PASTA_GOLD}"
    glue.purge_s3_path(destino, {"retentionPeriod": 0})

    sink = glue.getSink(
        path=destino,
        connection_type="s3",
        updateBehavior="UPDATE_IN_DATABASE",
        partitionKeys=[],
        enableUpdateCatalog=True,
        transformation_ctx="sink",
    )
    sink.setCatalogInfo(catalogDatabase=BANCO, catalogTableName=TABELA_GOLD)
    sink.setFormat("glueparquet", compression="snappy")
    sink.writeFrame(DynamicFrame.fromDF(gold, glue, "gold"))
    job.commit()


if __name__ == "__main__":
    main()
