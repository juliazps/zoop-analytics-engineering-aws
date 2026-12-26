# Zoop: pipeline de Analytics Engineering na AWS

Pipeline de dados em camadas (Bronze, Silver e Gold) para a Zoop, uma varejista fictícia de eletrônicos e eletrodomésticos.

## Etapas

| Etapa | Conteúdo | Situação |
|---|---|---|
| [1. ETL com Glue](01-etl-glue) | Tratamento de vendas, estoques e redes sociais | Pronta |
| 2. Análise com Athena | Consultas SQL sobre os dados tratados | Em construção |
| 3. Pipeline automatizada | Tabelas Gold e Step Functions | Em construção |
| 4. Dashboard | Visualização dos resultados | Em construção |

## Perguntas de negócio

1. Quais são os 10 produtos mais vendidos por região?
2. Quais são os 10 produtos com menor estoque restante?
3. Como as avaliações dos produtos impactam as vendas?

## Arquitetura

```mermaid
flowchart LR
    A[Arquivos .parquet] --> B[S3 Bronze]
    B -->|Glue ETL| C[S3 Silver]
    C -->|Glue ETL| D[S3 Gold]
    C --> E[Athena]
    D --> E
    D --> F[QuickSight]
    G[Step Functions] -. orquestra .-> C
    G -. orquestra .-> D
```

## Sobre este repositório

Fiz este projeto na AWS durante a [formação Engenharia de Analytics da Alura](https://www.alura.com.br/formacao-engenharia-analytics) e perdi o acesso aos arquivos originais. Esta é uma versão reconstruída, com mudanças minhas descritas em cada etapa. As transformações foram testadas localmente com PySpark. Os jobs desta versão ainda não foram executados no Glue.

Os dados e o projeto original são da Alura: [repositório do curso 1](https://github.com/alura-cursos/engenharia-analytics-pipeline-etl).

## Autora

Júlia Peres Silva
