# Etapa 1: ETL com AWS Glue

Trata as três bases da Zoop e leva os dados da camada Bronze para a Silver.

| Base | Linhas | Tratamento |
|---|---|---|
| Vendas | 10.000 | Junta dia, mês e ano em uma data, troca o estado pela sigla e preenche 100 categorias vazias |
| Estoques | 1.140 | Troca `_` por espaço no nome do produto e converte a data |
| Redes sociais | 10.000 | Separa a nota do texto do comentário |

## O que mudei em relação ao curso

- **Categorias vazias:** são preenchidas com a categoria que o mesmo produto tem nas outras vendas, sem uma lista fixa no código.
- **Siglas dos estados:** usam um mapa nativo do Spark em vez de UDF em Python.
- **Horário:** guarda data e hora juntas. Convertendo só a hora, o Spark completaria com a data de execução do job.
- **Nova execução:** cada job limpa o destino antes de gravar, para não duplicar a tabela.
- **Bucket:** é um parâmetro do job, e não um valor fixo no código.
- **Conferência:** cada tabela precisa ter o mesmo número de linhas da Bronze, chave única e nenhum valor nulo.

## Por que conferir as linhas

A Silver de vendas disponível no repositório do curso tem 13.120 linhas, mas a Bronze tem 10.000. São 3.119 linhas repetidas e uma quebrada. Somando a receita direto nela, o total sobe de R$ 15,9 milhões para R$ 21,0 milhões, 32% a mais. Por isso este projeto gera a Silver a partir da Bronze.

## Resultado

| Plataforma | Avaliações | Nota média | Negativas |
|---|---|---|---|
| Instagram | 1.522 | 3,91 | 14,8% |
| TikTok | 1.458 | 3,90 | 15,2% |
| X (Twitter) | 3.975 | 3,89 | 15,3% |
| Facebook | 3.045 | 3,87 | 15,6% |

A diferença entre as redes é muito pequena: a plataforma quase não muda a nota.

## Como rodar no computador

Precisa de Python e Java. Não usa AWS e não tem custo.

```bash
git clone https://github.com/alura-cursos/engenharia-analytics-pipeline-etl dados-alura
pip install -r requirements.txt
python rodar_local.py dados-alura/dados/bronze
```

## Como rodar na AWS

1. Envie os três arquivos da Bronze para o S3 e catalogue com um Crawler no banco `db_zoop`.
2. Confira se os nomes das tabelas batem com `TABELA_BRONZE` em cada job.
3. Crie um job Spark para cada arquivo de `jobs/`, com o parâmetro `--BUCKET`.
4. Aplique as regras de `qualidade/` no Glue Data Quality.

Glue, S3 e Athena podem gerar cobrança. Exclua os recursos ao terminar.
