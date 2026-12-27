-- Nota média nas redes sociais e unidades vendidas de cada produto.
-- A coluna correlacao se repete em todas as linhas: vai de -1 a 1, e perto de 0 não há relação.
WITH notas AS (
    SELECT produto, AVG(CAST(avaliacao AS DOUBLE)) AS nota_media
    FROM tb_redes_sociais_silver
    GROUP BY produto
),
vendas AS (
    SELECT produto, SUM(quantidade) AS unidades
    FROM tb_vendas_silver
    GROUP BY produto
)
SELECT
    n.produto,
    ROUND(n.nota_media, 2) AS nota_media,
    v.unidades,
    ROUND(CORR(CAST(v.unidades AS DOUBLE), n.nota_media) OVER (), 2) AS correlacao
FROM notas n
JOIN vendas v ON v.produto = n.produto
ORDER BY nota_media DESC, n.produto;
