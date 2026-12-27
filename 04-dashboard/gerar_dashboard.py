"""Gera o dashboard (index.html) a partir dos dados tratados nas etapas 1 e 3.

Antes, rode os dois scripts rodar_local.py, o da etapa 1 e o da etapa 3.
Uso: python gerar_dashboard.py
"""
import json
from pathlib import Path

import pandas as pd

AQUI = Path(__file__).parent
SILVER = AQUI.parent / "01-etl-glue" / "saida" / "silver"
GOLD = AQUI.parent / "03-pipeline-automatizada" / "saida" / "gold"


def registros(df):
    return json.loads(df.to_json(orient="records"))


def main():
    vendas = pd.read_parquet(SILVER / "tb_vendas_silver.parquet")
    estoque = pd.read_parquet(SILVER / "tb_estoque_silver.parquet")
    top_10 = pd.read_parquet(GOLD / "tb_top_10_produtos_por_regiao_gold.parquet")
    cobertura = pd.read_parquet(GOLD / "tb_cobertura_de_estoque_gold.parquet")
    avaliacoes = pd.read_parquet(GOLD / "tb_avaliacao_e_vendas_gold.parquet")

    movimento = estoque.groupby("produto", as_index=False).agg(
        entradas=("quantidade_novos_produtos", "sum"),
        vendidas=("quantidade_vendida", "sum"),
    )
    menor_estoque = cobertura.merge(movimento, on="produto").nsmallest(10, "saldo_final")

    dados = {
        "total": int(vendas["quantidade"].sum()),
        "regioes": registros(vendas.groupby("regiao_cliente", as_index=False)["quantidade"].sum()),
        "notas": registros(vendas.groupby("avaliacao", as_index=False)["quantidade"].sum()),
        "produtos": registros(top_10),
        "estoque": registros(menor_estoque),
        "correlacao": round(avaliacoes["nota_media"].corr(avaliacoes["unidades"]), 2),
    }
    texto = json.dumps(dados, ensure_ascii=False).replace("</", "<\\/")
    modelo = (AQUI / "modelo.html").read_text(encoding="utf-8")
    (AQUI / "index.html").write_text(modelo.replace("__DADOS__", texto), encoding="utf-8")
    print("Dashboard gerado em index.html")


if __name__ == "__main__":
    main()
