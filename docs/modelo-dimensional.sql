-- =============================================================================
-- DDL do Modelo Dimensional (Esquema Estrela) — MercadoFacil
-- Compatível com SQL ANSI (PostgreSQL / Amazon Redshift / SQLite 3.25+)
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 1. Dimensões
-- -----------------------------------------------------------------------------

CREATE TABLE dim_tempo (
    sk_tempo       INTEGER     PRIMARY KEY,
    data_completa  DATE        NOT NULL,
    ano            INTEGER     NOT NULL,
    trimestre      INTEGER     NOT NULL,
    mes            INTEGER     NOT NULL,
    dia            INTEGER     NOT NULL,
    dia_semana     INTEGER     NOT NULL,
    hora           INTEGER     NOT NULL
);

CREATE TABLE dim_produto (
    sk_produto      INTEGER        PRIMARY KEY,
    nk_product_id   BIGINT         NOT NULL,
    category        VARCHAR(64)    NOT NULL,
    brand           VARCHAR(64)    NOT NULL,
    title           VARCHAR(255)   NOT NULL,
    preco_catalogo  DECIMAL(12, 2) NOT NULL,
    valido_de       TIMESTAMP      NOT NULL,
    valido_ate      TIMESTAMP,
    registro_atual  BOOLEAN        NOT NULL DEFAULT TRUE
);

CREATE INDEX idx_dim_produto_nk_atual
    ON dim_produto (nk_product_id, registro_atual);

CREATE INDEX idx_dim_produto_category_brand
    ON dim_produto (category, brand);

CREATE TABLE dim_usuario (
    sk_usuario   INTEGER  PRIMARY KEY,
    nk_user_id   BIGINT   NOT NULL UNIQUE,
    user_bucket  INTEGER  NOT NULL
);

CREATE TABLE dim_tipo_evento (
    sk_tipo_evento  INTEGER      PRIMARY KEY,
    event_type      VARCHAR(32)  NOT NULL UNIQUE,
    etapa_funil     INTEGER      NOT NULL,
    gera_receita    BOOLEAN      NOT NULL
);

-- -----------------------------------------------------------------------------
-- 2. Tabelas Fato
-- -----------------------------------------------------------------------------

CREATE TABLE fato_evento_marketplace (
    sk_evento         BIGINT         PRIMARY KEY,
    nk_event_id       VARCHAR(64)    NOT NULL UNIQUE,
    sk_tempo          INTEGER        NOT NULL,
    sk_produto        INTEGER        NOT NULL,
    sk_usuario        INTEGER        NOT NULL,
    sk_tipo_evento    INTEGER        NOT NULL,
    valor_evento      DECIMAL(12, 2) NOT NULL,
    valor_receita     DECIMAL(12, 2) NOT NULL,
    flag_view         SMALLINT       NOT NULL DEFAULT 0,
    flag_add_to_cart  SMALLINT       NOT NULL DEFAULT 0,
    flag_purchase     SMALLINT       NOT NULL DEFAULT 0,
    epoch_ts          BIGINT         NOT NULL,
    CONSTRAINT fk_fato_evt_tempo
        FOREIGN KEY (sk_tempo) REFERENCES dim_tempo (sk_tempo),
    CONSTRAINT fk_fato_evt_produto
        FOREIGN KEY (sk_produto) REFERENCES dim_produto (sk_produto),
    CONSTRAINT fk_fato_evt_usuario
        FOREIGN KEY (sk_usuario) REFERENCES dim_usuario (sk_usuario),
    CONSTRAINT fk_fato_evt_tipo
        FOREIGN KEY (sk_tipo_evento) REFERENCES dim_tipo_evento (sk_tipo_evento),
    CONSTRAINT ck_fato_evt_preco_positivo
        CHECK (valor_evento > 0),
    CONSTRAINT ck_fato_evt_receita_nao_negativa
        CHECK (valor_receita >= 0)
);

CREATE INDEX idx_fato_evt_tempo_produto
    ON fato_evento_marketplace (sk_tempo, sk_produto);

CREATE TABLE fato_avaliacao_produto (
    sk_avaliacao  BIGINT       PRIMARY KEY,
    nk_review_id  VARCHAR(64)  NOT NULL UNIQUE,
    sk_produto    INTEGER      NOT NULL,
    rating        SMALLINT     NOT NULL,
    qtd_tokens    INTEGER      NOT NULL,
    sentiment     VARCHAR(8)   NOT NULL,
    CONSTRAINT fk_fato_aval_produto
        FOREIGN KEY (sk_produto) REFERENCES dim_produto (sk_produto),
    CONSTRAINT ck_fato_aval_rating
        CHECK (rating BETWEEN 1 AND 5),
    CONSTRAINT ck_fato_aval_sentiment
        CHECK (sentiment IN ('pos', 'neu', 'neg'))
);

-- -----------------------------------------------------------------------------
-- 3. Consulta Analítica de Negócio
-- -----------------------------------------------------------------------------
-- Pergunta de negócio:
--   "Quais são as 5 categorias de maior receita da MercadoFacil em 2024,
--    juntamente com o total de compras, o ticket médio, a taxa de conversão
--    de visualização para compra (view -> purchase) e a participação
--    percentual (pct_share) na receita total?"

WITH desempenho_categoria AS (
    SELECT
        p.category                                          AS category,
        SUM(f.flag_view)                                    AS total_views,
        SUM(f.flag_add_to_cart)                             AS total_add_to_cart,
        SUM(f.flag_purchase)                                AS total_compras,
        ROUND(SUM(f.valor_receita), 2)                      AS revenue,
        ROUND(
            SUM(f.valor_receita) / NULLIF(SUM(f.flag_purchase), 0),
            2
        )                                                   AS ticket_medio,
        ROUND(
            (SUM(f.flag_purchase) * 100.0) / NULLIF(SUM(f.flag_view), 0),
            2
        )                                                   AS taxa_conversao_pct
    FROM fato_evento_marketplace AS f
    INNER JOIN dim_produto AS p
        ON f.sk_produto = p.sk_produto
    INNER JOIN dim_tempo AS t
        ON f.sk_tempo = t.sk_tempo
    WHERE t.ano = 2024
    GROUP BY p.category
),
ranqueado AS (
    SELECT
        category,
        revenue,
        total_compras,
        ticket_medio,
        taxa_conversao_pct,
        ROW_NUMBER() OVER (
            ORDER BY revenue DESC, category ASC
        )                                                   AS rank_receita,
        ROUND(
            (revenue * 100.0) / NULLIF(SUM(revenue) OVER (), 0),
            2
        )                                                   AS pct_share
    FROM desempenho_categoria
)
SELECT
    rank_receita,
    category,
    revenue,
    pct_share,
    total_compras,
    ticket_medio,
    taxa_conversao_pct
FROM ranqueado
WHERE rank_receita <= 5
ORDER BY rank_receita ASC;

