"""Job do AWS Glue: por quantos meses dura o estoque atual de cada produto.

Parâmetros do job: --JOB_NAME (automático) e --BUCKET (nome do bucket S3).
"""
import sys

from pyspark.sql import DataFrame, Window, functions as F

BANCO = "db_zoop"
TABELAS_SILVER = ["tb_estoque_silver"]
TABELA_GOLD = "tb_cobertura_de_estoque_gold"
PASTA_GOLD = "gold/cobertura_de_estoque/"

MESES_DE_HISTORICO = 6


def transformar(estoque: DataFrame) -> DataFrame:
    ultimo_mes = F.broadcast(estoque.agg(F.max("data").alias("ultimo_mes")))
    estoque = estoque.crossJoin(ultimo_mes)

    # quantidade_em_estoque é o saldo no início do mês, por isso entram as entradas e saídas.
    saldo = estoque.where(F.col("data") == F.col("ultimo_mes")).select(
        "id_produto",
        "produto",
        (
            F.col("quantidade_em_estoque")
            + F.col("quantidade_novos_produtos")
            - F.col("quantidade_vendida")
        ).alias("saldo_final"),
    )

    # O último mês fica fora da média porque pode estar incompleto.
    ritmo = (
        estoque.where(F.col("data") >= F.add_months("ultimo_mes", -MESES_DE_HISTORICO))
        .where(F.col("data") < F.col("ultimo_mes"))
        .groupBy("id_produto")
        .agg(
            F.avg("quantidade_vendida").alias("venda_mensal"),
            F.avg("quantidade_novos_produtos").alias("entrada_mensal"),
        )
    )

    cobertura = F.col("saldo_final") / F.col("venda_mensal")
    return saldo.join(ritmo, "id_produto").select(
        F.rank().over(Window.orderBy(cobertura)).alias("posicao"),
        "produto",
        "saldo_final",
        F.round("venda_mensal", 1).alias("venda_mensal"),
        F.round("entrada_mensal", 1).alias("entrada_mensal"),
        F.round(cobertura, 1).alias("meses_de_cobertura"),
    )


def conferir(gold: DataFrame) -> None:
    """Interrompe o job antes de gravar se o resultado estiver errado."""
    if gold.isEmpty():
        raise ValueError("A tabela está vazia")
    if gold.count() != gold.select("produto").distinct().count():
        raise ValueError("Há produto repetido")
    if gold.where(F.col("meses_de_cobertura").isNull() | (F.col("saldo_final") < 0)).count():
        raise ValueError("Há produto sem cobertura calculada ou com saldo negativo")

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
