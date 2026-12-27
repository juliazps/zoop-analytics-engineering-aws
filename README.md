# Zoop: pipeline de Analytics Engineering na AWS

Pipeline de dados em camadas (Bronze, Silver e Gold) para a Zoop, uma varejista fictícia de eletrônicos e eletrodomésticos.

**[Abrir o dashboard](https://juliazps.github.io/zoop-analytics-engineering-aws/04-dashboard/)**

[![Dashboard com vendas por região e produto, estoque e avaliações](04-dashboard/dashboard.png)](https://juliazps.github.io/zoop-analytics-engineering-aws/04-dashboard/)

## Etapas

| Etapa | Conteúdo | Situação |
|---|---|---|
| [1. ETL com Glue](01-etl-glue) | Tratamento de vendas, estoques e redes sociais | Pronta |
| [2. Análise com Athena](02-analise-athena) | Respostas às perguntas de negócio com SQL | Pronta |
| [3. Pipeline automatizada](03-pipeline-automatizada) | Tabelas Gold e Step Functions | Pronta |
| [4. Dashboard](04-dashboard) | Página interativa com os resultados | Pronta |

## Perguntas de negócio

| Pergunta | Resposta |
|---|---|
| O que vende mais em cada região? | Smartphone no Sudeste, liquidificador no Nordeste, relógio inteligente no Centro-Oeste e no Norte, secador de cabelo no Sul |
| Quais produtos precisam de reposição? | Nenhum com urgência. O menor estoque dura cerca de 9 meses, e o total quase quadruplicou em 3 anos |
| As avaliações impactam as vendas? | Os dados não mostram relação (correlação de -0,03) |

Os detalhes estão na [etapa 2](02-analise-athena).

## Arquitetura

```mermaid
flowchart LR
    A[Arquivos .parquet] --> B[S3 Bronze]
    B -->|Glue ETL| C[S3 Silver]
    C -->|Glue ETL| D[S3 Gold]
    C --> E[Athena]
    D --> E
    C --> F[Dashboard]
    D --> F
    G[Step Functions] -. orquestra .-> C
    G -. orquestra .-> D
```

## Sobre este repositório

Fiz este projeto na AWS durante a [formação Engenharia de Analytics da Alura](https://www.alura.com.br/formacao-engenharia-analytics) e perdi o acesso aos arquivos originais. Esta é uma versão reconstruída, com mudanças minhas descritas em cada etapa. O projeto original foi executado e testado na AWS, conforme demonstrado no curso. Nesta versão, as transformações foram testadas localmente com PySpark, as consultas com DuckDB, e a definição da Step Function passou por um validador.

Os dados e o projeto original são da Alura: repositórios do [curso 1](https://github.com/alura-cursos/engenharia-analytics-pipeline-etl), do [curso 2](https://github.com/alura-cursos/engenharia-analytics-analises-athena-glue) e do [curso 3](https://github.com/alura-cursos/engenharia-de-analytics-pipeline-automatizada).

## Autora

Júlia Peres Silva
