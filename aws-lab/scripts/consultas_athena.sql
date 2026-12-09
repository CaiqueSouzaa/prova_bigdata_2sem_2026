-- =============================================================================
-- Consultas analíticas no Amazon Athena sobre a camada gold (mercadofacil_gold_db)
-- =============================================================================

-- 1. Tabela Gold 1: Receita por categoria (mesma regra do estágio sql)
SELECT
    category,
    CAST(revenue AS DECIMAL(18, 2)) AS revenue,
    total_compras,
    CAST(ticket_medio AS DECIMAL(18, 2)) AS ticket_medio
FROM mercadofacil_gold_db.receita_por_categoria
ORDER BY revenue DESC, category ASC;

-- 2. Tabela Gold 2: Funil de conversão por categoria e marca
SELECT
    category,
    brand,
    views,
    add_to_cart,
    purchases,
    taxa_conversao_pct,
    CAST(receita_total AS DECIMAL(18, 2)) AS receita_total
FROM mercadofacil_gold_db.funil_por_categoria_marca
ORDER BY receita_total DESC
LIMIT 10;

-- 3A. Benchmark físico (Organização A): Parquet plano sem particionamento
SELECT
    category,
    COUNT(*) AS qtd_compras,
    ROUND(SUM(price), 2) AS receita_eletronicos
FROM mercadofacil_gold_db.eventos_enriquecidos_flat
WHERE event_type = 'purchase'
  AND category = 'eletronicos'
GROUP BY category;

-- 3B. Benchmark físico (Organização B): Parquet particionado por (event_type, category)
SELECT
    category,
    COUNT(*) AS qtd_compras,
    ROUND(SUM(price), 2) AS receita_eletronicos
FROM mercadofacil_gold_db.eventos_enriquecidos_particionado
WHERE event_type = 'purchase'
  AND category = 'eletronicos'
GROUP BY category;

