# Etapa 2: análise com Athena

Responde às três perguntas de negócio da Zoop com SQL, a partir das tabelas Silver da [etapa 1](../01-etl-glue).

## 1. O que vende mais em cada região, e qual canal vende melhor?

![Cinco produtos mais vendidos em cada região](graficos/top_produtos_por_regiao.png)

A liderança é apertada: no Norte, o primeiro colocado tem só uma unidade a mais que o segundo.

| Canal | Vendas | Receita | Participação | Ticket médio |
|---|---|---|---|---|
| E-commerce | 3.381 | R$ 5,36 milhões | 33,6% | R$ 1.585 |
| Loja 1 | 3.358 | R$ 5,33 milhões | 33,4% | R$ 1.586 |
| Loja 2 | 3.261 | R$ 5,26 milhões | 33,0% | R$ 1.613 |

O e-commerce tem a maior receita, mas os três canais estão praticamente empatados.

Consultas: [top 10 por região](consultas/01_top_produtos_por_regiao.sql) e [desempenho por canal](consultas/02_desempenho_por_canal.sql)

## 2. Quais produtos precisam de reposição?

**Nenhum com urgência.** O forno elétrico é o primeiro da fila, e o estoque dele ainda dura cerca de 9 meses.

![Meses de cobertura de estoque por produto](graficos/cobertura_de_estoque.png)

O problema parece ser o contrário, estoque demais. Entre julho de 2021 e agosto de 2024, o saldo total passou de 3.000 para 11.702 unidades, porque entraram 28.780 e saíram 20.078. O ferro de passar roupa tem estoque para quase 4 anos.

A ordem de atenção é forno elétrico, smartphone, chuveiro elétrico, ventilador de teto e liquidificador. O smartphone e o liquidificador merecem mais cuidado, porque vendem mais do que recebem por mês.

Consulta: [cobertura de estoque](consultas/03_cobertura_de_estoque.sql)

## 3. As avaliações nas redes sociais impactam as vendas?

**Estes dados não mostram relação.** A correlação entre a nota média e as unidades vendidas de cada produto é de -0,03, praticamente zero.

![Nota média e unidades vendidas por produto](graficos/avaliacao_e_vendas.png)

Há também um limite nos dados: cada avaliação corresponde a uma venda, com o mesmo produto e a mesma nota, e foi feita de 7 a 60 dias depois. Ela é consequência daquela compra, não a causa. Além disso, as médias variam pouco, de 3,73 a 4,02. Para medir impacto de verdade, seria preciso ter avaliações de quem não comprou ou um teste controlado.

Consultas: [avaliação e vendas](consultas/04_avaliacao_e_vendas.sql) e [origem das avaliações](consultas/05_origem_das_avaliacoes.sql)

## O que mudei em relação ao curso

- **Avaliações e vendas:** o curso junta as duas tabelas só pelo nome do produto. Assim, cada avaliação se combina com todas as vendas daquele produto, e as 20.078 unidades vendidas viram 6,7 milhões. Notas altas parecem vender mais apenas porque há mais avaliações com nota alta. Aqui, cada tabela é resumida por produto antes da junção.
- **Reposição:** a consulta do curso soma o estoque de todos os meses, e o gráfico mistura meses diferentes, então o mesmo produto aparece mais de uma vez, com saldos de 2021 e 2022. Aqui, uso só o saldo mais recente e comparo com o ritmo de vendas.

## Como calculei

- **Mais vendidos:** por unidades. Empates dividem a mesma posição, então uma região pode ter mais de 10 produtos.
- **Saldo de estoque:** estoque no início do mês, mais entradas, menos vendas. A conta fecha com o mês seguinte em todos os casos.
- **Cobertura:** saldo de agosto de 2024 dividido pela venda média de fevereiro a julho. Agosto fica fora da média porque só tem vendas até o dia 19.

## Como rodar no computador

Rode antes a [etapa 1](../01-etl-glue). Depois, nesta pasta:

```bash
pip install -r requirements.txt
python analise_local.py
```

O script converte as consultas do Athena para o DuckDB, mostra os resultados e gera os gráficos. Não usa AWS e não tem custo.

## Como rodar no Athena

Selecione o banco `db_zoop` no editor, defina um bucket para os resultados e execute os arquivos de `consultas/`. O Athena cobra pelo volume de dados lido.
