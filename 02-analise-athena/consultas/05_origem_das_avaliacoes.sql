-- Confere se cada avaliação nas redes corresponde a uma venda, e quantos dias depois foi feita.
SELECT
    COUNT(*) AS avaliacoes,
    SUM(CASE WHEN v.produto = r.produto THEN 1 ELSE 0 END) AS mesmo_produto,
    SUM(CASE WHEN v.avaliacao = r.avaliacao THEN 1 ELSE 0 END) AS mesma_nota,
    MIN(date_diff('day', v.data, r.data)) AS minimo_de_dias,
    MAX(date_diff('day', v.data, r.data)) AS maximo_de_dias
FROM tb_redes_sociais_silver r
JOIN tb_vendas_silver v ON v.id_venda = r.id_social;
