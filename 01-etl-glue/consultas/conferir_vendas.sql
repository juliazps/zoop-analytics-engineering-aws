-- Confere se a tabela de vendas tem uma linha por venda e mostra a receita total.
-- Se linhas e vendas forem diferentes, há duplicidade e a receita está errada.
SELECT
    COUNT(*) AS linhas,
    COUNT(DISTINCT id_venda) AS vendas,
    SUM(preco_unitario * quantidade) AS receita
FROM tb_vendas_silver;
