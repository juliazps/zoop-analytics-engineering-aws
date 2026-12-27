"""Job do AWS Glue: nota nas redes sociais e vendas de cada produto.

Parâmetros do job: --JOB_NAME (automático) e --BUCKET (nome do bucket S3).
"""
import sys

from pyspark.sql import DataFrame, functions as F

BANCO = "db_zoop"
TABELAS_SILVER = ["tb_redes_sociais_silver", "tb_vendas_silver"]
TABELA_GOLD = "tb_avaliacao_e_vendas_gold"
PASTA_GOLD = "gold/avaliacao_e_vendas/"


def transformar(redes: DataFrame, vendas: DataFrame) -> DataFrame:
    # Cada tabela é resumida antes da junção. Juntar direto pelo produto multiplicaria as linhas.
    notas = redes.groupBy("produto").agg(
        F.count("*").alias("avaliacoes"),
        F.round(F.avg("avaliacao"), 2).alias("nota_media"),
        F.round(100 * F.avg((F.col("avaliacao") <= 2).cast("int")), 1).alias("pct_negativas"),
    )
    totais = vendas.groupBy("produto").agg(
        F.sum("quantidade").alias("unidades"),
        F.sum(F.col("preco_unitario") * F.col("quantidade")).alias("receita"),
    )
    return notas.join(totais, "produto")


def conferir(gold: DataFrame) -> None:
    """Interrompe o job antes de gravar se o resultado estiver errado."""
    if gold.isEmpty():
        raise ValueError("A tabela está vazia")
    if gold.count() != gold.select("produto").distinct().count():
        raise ValueError("Há produto repetido")
    if gold.where(F.col("nota_media").isNull() | ~F.col("nota_media").between(1, 5)).count():
        raise ValueError("Há nota média vazia ou fora do intervalo de 1 a 5")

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
