-- Nota média e percentual de avaliações negativas (1 ou 2) em cada rede social.
SELECT
    plataforma,
    COUNT(*) AS avaliacoes,
    ROUND(AVG(avaliacao), 2) AS nota_media,
    ROUND(100.0 * SUM(CASE WHEN avaliacao <= 2 THEN 1 ELSE 0 END) / COUNT(*), 1) AS pct_negativas
FROM tb_redes_sociais_silver
GROUP BY plataforma
ORDER BY nota_media DESC;
