-- Por quantos meses o estoque atual de cada produto dura, no ritmo recente de vendas.
-- Os primeiros da lista são os que precisam de reposição antes.
WITH ultima AS (
    SELECT MAX(data) AS mes FROM tb_estoque_silver
),
saldo AS (
    -- quantidade_em_estoque é o saldo no início do mês, por isso entram as entradas e saídas.
    SELECT
        e.id_produto,
        e.produto,
        e.quantidade_em_estoque + e.quantidade_novos_produtos - e.quantidade_vendida AS saldo_final
    FROM tb_estoque_silver e
    JOIN ultima u ON e.data = u.mes
),
ritmo AS (
    -- Seis meses completos. O último mês fica fora porque só tem vendas até o dia 19.
    SELECT
        e.id_produto,
        AVG(CAST(e.quantidade_vendida AS DOUBLE)) AS venda_mensal,
        AVG(CAST(e.quantidade_novos_produtos AS DOUBLE)) AS entrada_mensal
    FROM tb_estoque_silver e
    CROSS JOIN ultima u
    WHERE e.data >= date_add('month', -6, u.mes)
      AND e.data < u.mes
    GROUP BY e.id_produto
)
SELECT
    s.produto,
    s.saldo_final,
    ROUND(r.venda_mensal, 1) AS venda_mensal,
    ROUND(r.entrada_mensal, 1) AS entrada_mensal,
    ROUND(s.saldo_final / r.venda_mensal, 1) AS meses_de_cobertura
FROM saldo s
JOIN ritmo r ON r.id_produto = s.id_produto
ORDER BY meses_de_cobertura, s.produto;
