-- Vendas, receita, participação e ticket médio de cada canal.
SELECT
    canal_venda,
    COUNT(*) AS vendas,
    SUM(preco_unitario * quantidade) AS receita,
    ROUND(
        100 * SUM(preco_unitario * quantidade) / SUM(SUM(preco_unitario * quantidade)) OVER (),
        1
    ) AS pct_receita,
    ROUND(AVG(preco_unitario * quantidade), 2) AS ticket_medio
FROM tb_vendas_silver
GROUP BY canal_venda
ORDER BY receita DESC;
