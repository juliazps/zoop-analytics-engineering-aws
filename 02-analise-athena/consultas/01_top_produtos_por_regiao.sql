-- Os 10 produtos mais vendidos, em unidades, em cada região.
WITH vendas_por_produto AS (
    SELECT
        regiao_cliente,
        produto,
        SUM(quantidade) AS unidades,
        SUM(preco_unitario * quantidade) AS receita
    FROM tb_vendas_silver
    GROUP BY regiao_cliente, produto
),
ranking AS (
    SELECT
        *,
        RANK() OVER (PARTITION BY regiao_cliente ORDER BY unidades DESC) AS posicao
    FROM vendas_por_produto
)
SELECT regiao_cliente, posicao, produto, unidades, receita
FROM ranking
WHERE posicao <= 10
ORDER BY regiao_cliente, posicao, produto;
