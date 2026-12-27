"""Roda as consultas no próprio computador e gera os gráficos do README.

As consultas foram escritas para o Athena. Aqui elas são convertidas para o DuckDB,
então dá para testar sem AWS e sem custo.

Antes, rode a etapa 1: python ../01-etl-glue/rodar_local.py CAMINHO_DA_PASTA_BRONZE
Uso: python analise_local.py
"""
from pathlib import Path

import duckdb
import matplotlib.pyplot as plt
import sqlglot

AQUI = Path(__file__).parent
SILVER = AQUI.parent / "01-etl-glue" / "saida" / "silver"
GRAFICOS = AQUI / "graficos"

AZUL, CINZA = "#257de0", "#c2c2c2"
TEXTO, TEXTO_SECUNDARIO, GRADE = "#191919", "#666666", "#e7e7e7"


def consultar(conexao, arquivo):
    sql = arquivo.read_text(encoding="utf-8")
    return conexao.sql(sqlglot.transpile(sql, read="athena", write="duckdb")[0]).df()


def criar_grafico(titulo, subtitulo, altura):
    fig, ax = plt.subplots(figsize=(9, altura), layout="constrained")
    fig.suptitle(titulo, x=0.01, ha="left", fontsize=14, fontweight="bold", color=TEXTO)
    ax.set_title(subtitulo, loc="left", fontsize=10, color=TEXTO_SECUNDARIO, pad=10)
    ax.spines[["top", "right", "left", "bottom"]].set_visible(False)
    ax.tick_params(length=0, colors=TEXTO_SECUNDARIO, labelsize=9)
    ax.set_axisbelow(True)
    return fig, ax


def grafico_regioes(df):
    df = df[df["posicao"] <= 5]
    regioes = df.groupby("regiao_cliente")["unidades"].max().sort_values(ascending=False).index
    fig, eixos = plt.subplots(3, 2, figsize=(9, 8), layout="constrained")
    fig.suptitle(
        "Cada região tem um ranking diferente\n", x=0.01, ha="left",
        fontsize=14, fontweight="bold", color=TEXTO,
    )
    fig.text(
        0.012, 0.945, "5 produtos mais vendidos, em unidades, com os empates. Cada região tem sua própria escala.",
        fontsize=10, color=TEXTO_SECUNDARIO,
    )
    for ax, regiao in zip(eixos.flat, regioes):
        top = df[df["regiao_cliente"] == regiao].iloc[::-1]
        barras = ax.barh(top["produto"], top["unidades"], color=AZUL, height=0.6)
        ax.bar_label(barras, fmt="%d", padding=4, fontsize=9, color=TEXTO)
        ax.set_title(regiao, loc="left", fontsize=11, fontweight="bold", color=TEXTO)
        ax.spines[["top", "right", "left", "bottom"]].set_visible(False)
        ax.tick_params(length=0, colors=TEXTO_SECUNDARIO, labelsize=9)
        ax.set_xticks([])
        ax.margins(x=0.12)
    for ax in eixos.flat[len(regioes):]:
        ax.set_visible(False)
    fig.savefig(GRAFICOS / "top_produtos_por_regiao.png", dpi=150)


def grafico_cobertura(df):
    df = df.iloc[::-1]
    fig, ax = criar_grafico(
        "Nenhum produto está perto de acabar",
        "Meses que o estoque dura no ritmo de vendas de fev. a jul. de 2024. Em azul, os 5 menores.",
        8,
    )
    cores = [CINZA] * (len(df) - 5) + [AZUL] * 5
    barras = ax.barh(df["produto"], df["meses_de_cobertura"], color=cores, height=0.65)
    rotulos = [f"{v:.1f}".replace(".", ",") for v in df["meses_de_cobertura"]]
    ax.bar_label(barras, rotulos, padding=4, fontsize=9, color=TEXTO)
    ax.set_xticks([])
    ax.margins(y=0.01)
    fig.savefig(GRAFICOS / "cobertura_de_estoque.png", dpi=150)


def grafico_avaliacao(df):
    fig, ax = criar_grafico(
        "Nota mais alta não significa mais vendas",
        "Cada ponto é um produto. A escala começa em 3,6 na nota e em 550 nas unidades.",
        5,
    )
    ax.scatter(df["nota_media"], df["unidades"], s=60, color=AZUL, edgecolor="white", linewidth=1.5)
    ax.grid(color=GRADE, linewidth=0.8)
    ax.set_xlim(3.6, 4.1)
    ax.set_ylim(550, 770)
    ax.set_xlabel("Nota média nas redes sociais", color=TEXTO_SECUNDARIO)
    ax.set_ylabel("Unidades vendidas", color=TEXTO_SECUNDARIO)
    ax.xaxis.set_major_formatter(lambda v, _: f"{v:.1f}".replace(".", ","))
    fig.savefig(GRAFICOS / "avaliacao_e_vendas.png", dpi=150)


def main():
    conexao = duckdb.connect()
    for tabela in ("tb_vendas_silver", "tb_estoque_silver", "tb_redes_sociais_silver"):
        arquivo = SILVER / f"{tabela}.parquet"
        conexao.read_parquet(str(arquivo)).create_view(tabela)

    resultados = {}
    for arquivo in sorted((AQUI / "consultas").glob("*.sql")):
        resultados[arquivo.stem] = consultar(conexao, arquivo)
        print(f"\n{arquivo.name}\n{resultados[arquivo.stem].to_string(index=False)}")

    GRAFICOS.mkdir(exist_ok=True)
    grafico_regioes(resultados["01_top_produtos_por_regiao"])
    grafico_cobertura(resultados["03_cobertura_de_estoque"])
    grafico_avaliacao(resultados["04_avaliacao_e_vendas"])


if __name__ == "__main__":
    main()
