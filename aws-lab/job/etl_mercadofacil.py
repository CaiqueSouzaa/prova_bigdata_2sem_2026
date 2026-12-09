"""Job PySpark da plataforma MercadoFacil (arquitetura Medallion: raw -> silver -> gold).

Projetado para executar de forma idêntica tanto no **AWS Glue 4.0** (``glueetl``)
sobre buckets Amazon S3 quanto **localmente** (em container Docker) sobre
diretórios em disco com volume reduzido.

Uso local ou no AWS Glue:
    python3 aws-lab/job/etl_mercadofacil.py \
        --raw-path <caminho_ou_s3_raw> \
        --silver-path <caminho_ou_s3_silver> \
        --quarentena-path <caminho_ou_s3_quarentena> \
        --gold-path <caminho_ou_s3_gold>
"""
from __future__ import annotations

import argparse
from typing import Dict, Sequence, Tuple

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

EVENT_TYPES_VALIDOS = ("view", "add_to_cart", "purchase")

SCHEMA_EVENTS_RAW = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("price", StringType(), True),
        StructField("ts", StringType(), True),
    ]
)

SCHEMA_PRODUCTS_RAW = StructType(
    [
        StructField("product_id", StringType(), True),
        StructField("category", StringType(), True),
        StructField("brand", StringType(), True),
        StructField("price", StringType(), True),
        StructField("title", StringType(), True),
    ]
)

SCHEMA_REVIEWS_RAW = StructType(
    [
        StructField("review_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("rating", StringType(), True),
        StructField("text", StringType(), True),
    ]
)


def _juntar_caminho(base: str, filho: str) -> str:
    """Concatena prefixo S3 ou caminho local preservando separador '/'."""
    return f"{base.rstrip('/')}/{filho.lstrip('/')}"


def _criar_spark(app_name: str = "mercadofacil-etl-medallion") -> SparkSession:
    """Obtém a SparkSession do Glue ou inicializa uma sessão local offline."""
    ativa = SparkSession.getActiveSession()
    if ativa is not None:
        return ativa

    builder = SparkSession.builder.appName(app_name)
    # Em execução local (fora do cluster Glue), garante configuração offline estável.
    builder = (
        builder.config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "snappy")
    )
    sessao = builder.getOrCreate()
    sessao.sparkContext.setLogLevel("WARN")
    return sessao


def _montar_motivos(regras: Sequence[Tuple[F.Column, str]]) -> F.Column:
    """Combina motivos de rejeição ativos em uma única string separada por ';'."""
    expressoes = [F.when(condicao, F.lit(codigo)) for condicao, codigo in regras]
    return F.concat_ws(";", *expressoes)


def validar_events(df_raw: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Aplica as regras Silver em ``events`` e separa válidos de quarentena."""
    df_base = (
        df_raw.withColumn("event_id_trim", F.trim(F.col("event_id")))
        .withColumn("event_type_trim", F.trim(F.col("event_type")))
        .withColumn("user_id_cast", F.col("user_id").cast("bigint"))
        .withColumn("product_id_cast", F.col("product_id").cast("bigint"))
        .withColumn("price_cast", F.col("price").cast("double"))
        .withColumn("ts_cast", F.col("ts").cast("bigint"))
    )

    nulo_obrigatorio = (
        F.col("event_id_trim").isNull()
        | (F.col("event_id_trim") == "")
        | F.col("user_id").isNull()
        | (F.trim(F.col("user_id")) == "")
        | F.col("product_id").isNull()
        | (F.trim(F.col("product_id")) == "")
        | F.col("event_type_trim").isNull()
        | (F.col("event_type_trim") == "")
        | F.col("price").isNull()
        | (F.trim(F.col("price")) == "")
        | F.col("ts").isNull()
        | (F.trim(F.col("ts")) == "")
    )

    tipo_invalido = (
        (~nulo_obrigatorio)
        & (
            F.col("user_id_cast").isNull()
            | F.col("product_id_cast").isNull()
            | F.col("price_cast").isNull()
            | F.col("ts_cast").isNull()
        )
    )

    event_type_invalido = (
        F.col("event_type_trim").isNotNull()
        & (F.col("event_type_trim") != "")
        & (~F.col("event_type_trim").isin(*EVENT_TYPES_VALIDOS))
    )

    preco_invalido = F.col("price_cast").isNotNull() & (
        F.isnan(F.col("price_cast"))
        | (F.col("price_cast") <= 0.0)
        | (F.col("price_cast") == float("inf"))
        | (F.col("price_cast") == float("-inf"))
    )

    ts_invalido = F.col("ts_cast").isNotNull() & (F.col("ts_cast") <= 0)

    motivos_validacao = _montar_motivos(
        [
            (nulo_obrigatorio, "campo_obrigatorio_nulo"),
            (tipo_invalido, "tipo_invalido"),
            (event_type_invalido, "event_type_fora_do_dominio"),
            (preco_invalido, "preco_invalido"),
            (ts_invalido, "timestamp_invalido"),
        ]
    )

    df_marcado = df_base.withColumn("motivo_validacao", motivos_validacao)

    df_rejeitados_base = df_marcado.filter(F.col("motivo_validacao") != "").select(
        F.col("event_id"),
        F.col("user_id"),
        F.col("product_id"),
        F.col("event_type"),
        F.col("price"),
        F.col("ts"),
        F.col("motivo_validacao").alias("motivo_rejeicao"),
    )

    df_candidatos = df_marcado.filter(F.col("motivo_validacao") == "")

    janela_dup = Window.partitionBy("event_id_trim").orderBy(
        F.col("ts_cast").asc(),
        F.col("product_id_cast").asc(),
        F.col("price_cast").asc(),
    )
    df_dedup = df_candidatos.withColumn("_rn", F.row_number().over(janela_dup))

    df_duplicados = df_dedup.filter(F.col("_rn") > 1).select(
        F.col("event_id"),
        F.col("user_id"),
        F.col("product_id"),
        F.col("event_type"),
        F.col("price"),
        F.col("ts"),
        F.lit("event_id_duplicado").alias("motivo_rejeicao"),
    )

    df_quarentena = (
        df_rejeitados_base.unionByName(df_duplicados)
        .withColumn("tabela_origem", F.lit("events"))
        .withColumn("processado_em", F.current_timestamp())
    )

    df_silver = df_dedup.filter(F.col("_rn") == 1).select(
        F.col("event_id_trim").alias("event_id"),
        F.col("user_id_cast").alias("user_id"),
        F.col("product_id_cast").alias("product_id"),
        F.col("event_type_trim").alias("event_type"),
        F.col("price_cast").alias("price"),
        F.col("ts_cast").alias("ts"),
        F.to_date(F.from_unixtime(F.col("ts_cast"))).alias("event_date"),
    )

    return df_silver, df_quarentena


def validar_products(df_raw: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Aplica as regras Silver em ``products`` e separa válidos de quarentena."""
    df_base = (
        df_raw.withColumn("product_id_cast", F.col("product_id").cast("bigint"))
        .withColumn("category_trim", F.trim(F.col("category")))
        .withColumn("brand_trim", F.trim(F.col("brand")))
        .withColumn("price_cast", F.col("price").cast("double"))
        .withColumn("title_trim", F.trim(F.col("title")))
    )

    nulo_obrigatorio = (
        F.col("product_id").isNull()
        | (F.trim(F.col("product_id")) == "")
        | F.col("category_trim").isNull()
        | (F.col("category_trim") == "")
        | F.col("brand_trim").isNull()
        | (F.col("brand_trim") == "")
        | F.col("price").isNull()
        | (F.trim(F.col("price")) == "")
        | F.col("title_trim").isNull()
        | (F.col("title_trim") == "")
    )

    tipo_invalido = (~nulo_obrigatorio) & (
        F.col("product_id_cast").isNull() | F.col("price_cast").isNull()
    )

    preco_invalido = F.col("price_cast").isNotNull() & (
        F.isnan(F.col("price_cast"))
        | (F.col("price_cast") <= 0.0)
        | (F.col("price_cast") == float("inf"))
        | (F.col("price_cast") == float("-inf"))
    )

    motivos_validacao = _montar_motivos(
        [
            (nulo_obrigatorio, "campo_obrigatorio_nulo"),
            (tipo_invalido, "tipo_invalido"),
            (preco_invalido, "preco_invalido"),
        ]
    )

    df_marcado = df_base.withColumn("motivo_validacao", motivos_validacao)

    df_rejeitados_base = df_marcado.filter(F.col("motivo_validacao") != "").select(
        F.col("product_id"),
        F.col("category"),
        F.col("brand"),
        F.col("price"),
        F.col("title"),
        F.col("motivo_validacao").alias("motivo_rejeicao"),
    )

    df_candidatos = df_marcado.filter(F.col("motivo_validacao") == "")
    janela_dup = Window.partitionBy("product_id_cast").orderBy(
        F.col("category_trim").asc(),
        F.col("title_trim").asc(),
    )
    df_dedup = df_candidatos.withColumn("_rn", F.row_number().over(janela_dup))

    df_duplicados = df_dedup.filter(F.col("_rn") > 1).select(
        F.col("product_id"),
        F.col("category"),
        F.col("brand"),
        F.col("price"),
        F.col("title"),
        F.lit("product_id_duplicado").alias("motivo_rejeicao"),
    )

    df_quarentena = (
        df_rejeitados_base.unionByName(df_duplicados)
        .withColumn("tabela_origem", F.lit("products"))
        .withColumn("processado_em", F.current_timestamp())
    )

    df_silver = df_dedup.filter(F.col("_rn") == 1).select(
        F.col("product_id_cast").alias("product_id"),
        F.col("category_trim").alias("category"),
        F.col("brand_trim").alias("brand"),
        F.col("price_cast").alias("price"),
        F.col("title_trim").alias("title"),
    )

    return df_silver, df_quarentena


def validar_reviews(df_raw: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Aplica as regras Silver em ``reviews`` e separa válidos de quarentena."""
    df_base = (
        df_raw.withColumn("review_id_trim", F.trim(F.col("review_id")))
        .withColumn("product_id_cast", F.col("product_id").cast("bigint"))
        .withColumn("rating_cast", F.col("rating").cast("int"))
        .withColumn("text_trim", F.trim(F.col("text")))
    )

    nulo_obrigatorio = (
        F.col("review_id_trim").isNull()
        | (F.col("review_id_trim") == "")
        | F.col("product_id").isNull()
        | (F.trim(F.col("product_id")) == "")
        | F.col("rating").isNull()
        | (F.trim(F.col("rating")) == "")
        | F.col("text_trim").isNull()
        | (F.col("text_trim") == "")
    )

    tipo_invalido = (~nulo_obrigatorio) & (
        F.col("product_id_cast").isNull() | F.col("rating_cast").isNull()
    )

    rating_invalido = F.col("rating_cast").isNotNull() & (
        (F.col("rating_cast") < 1) | (F.col("rating_cast") > 5)
    )

    motivos_validacao = _montar_motivos(
        [
            (nulo_obrigatorio, "campo_obrigatorio_nulo"),
            (tipo_invalido, "tipo_invalido"),
            (rating_invalido, "rating_fora_do_dominio"),
        ]
    )

    df_marcado = df_base.withColumn("motivo_validacao", motivos_validacao)

    df_rejeitados_base = df_marcado.filter(F.col("motivo_validacao") != "").select(
        F.col("review_id"),
        F.col("product_id"),
        F.col("rating"),
        F.col("text"),
        F.col("motivo_validacao").alias("motivo_rejeicao"),
    )

    df_candidatos = df_marcado.filter(F.col("motivo_validacao") == "")
    janela_dup = Window.partitionBy("review_id_trim").orderBy(
        F.col("product_id_cast").asc(),
        F.col("rating_cast").asc(),
    )
    df_dedup = df_candidatos.withColumn("_rn", F.row_number().over(janela_dup))

    df_duplicados = df_dedup.filter(F.col("_rn") > 1).select(
        F.col("review_id"),
        F.col("product_id"),
        F.col("rating"),
        F.col("text"),
        F.lit("review_id_duplicado").alias("motivo_rejeicao"),
    )

    df_quarentena = (
        df_rejeitados_base.unionByName(df_duplicados)
        .withColumn("tabela_origem", F.lit("reviews"))
        .withColumn("processado_em", F.current_timestamp())
    )

    df_silver = df_dedup.filter(F.col("_rn") == 1).select(
        F.col("review_id_trim").alias("review_id"),
        F.col("product_id_cast").alias("product_id"),
        F.col("rating_cast").alias("rating"),
        F.col("text_trim").alias("text"),
    )

    return df_silver, df_quarentena


def construir_tabelas_gold(
    df_events_silver: DataFrame, df_products_silver: DataFrame
) -> Dict[str, DataFrame]:
    """Constrói as tabelas analíticas da camada Gold a partir da Silver validada."""
    df_enriquecido = (
        df_events_silver.alias("e")
        .join(
            df_products_silver.alias("p"),
            F.col("e.product_id") == F.col("p.product_id"),
            how="inner",
        )
        .select(
            F.col("e.event_id").alias("event_id"),
            F.col("e.user_id").alias("user_id"),
            F.col("e.product_id").alias("product_id"),
            F.col("e.event_type").alias("event_type"),
            F.col("e.price").alias("price"),
            F.col("e.ts").alias("ts"),
            F.col("e.event_date").alias("event_date"),
            F.col("p.category").alias("category"),
            F.col("p.brand").alias("brand"),
        )
    )

    # Tabela Gold 1 (obrigatória): receita por categoria — mesma regra do estágio sql.
    df_receita_categoria = (
        df_enriquecido.filter(F.col("event_type") == "purchase")
        .groupBy("category")
        .agg(
            F.round(F.sum("price"), 2).alias("revenue"),
            F.count("*").alias("total_compras"),
            F.round(F.avg("price"), 2).alias("ticket_medio"),
        )
        .orderBy(F.col("category").asc())
    )

    # Tabela Gold 2: funil de conversão e receita por categoria e marca.
    df_funil_marca = (
        df_enriquecido.groupBy("category", "brand")
        .agg(
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("views"),
            F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).alias(
                "add_to_cart"
            ),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias(
                "purchases"
            ),
            F.round(
                F.sum(
                    F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(
                        F.lit(0.0)
                    )
                ),
                2,
            ).alias("receita_total"),
        )
        .withColumn(
            "taxa_conversao_pct",
            F.when(
                F.col("views") > 0,
                F.round((F.col("purchases") / F.col("views")) * 100.0, 2),
            ).otherwise(F.lit(0.0)),
        )
        .orderBy(F.col("category").asc(), F.col("brand").asc())
    )

    return {
        "receita_por_categoria": df_receita_categoria,
        "funil_por_categoria_marca": df_funil_marca,
        "eventos_enriquecidos": df_enriquecido,
    }


def executar_etl(
    raw_path: str,
    silver_path: str,
    quarentena_path: str,
    gold_path: str,
    spark: SparkSession | None = None,
) -> Dict[str, int]:
    """Executa o fluxo completo ``raw -> silver (+ quarentena) -> gold``."""
    gerenciar_spark = spark is None
    sessao = spark if spark is not None else _criar_spark()

    try:
        # 1. Leitura RAW
        df_events_raw = sessao.read.schema(SCHEMA_EVENTS_RAW).json(
            _juntar_caminho(raw_path, "events.jsonl")
        )
        df_products_raw = (
            sessao.read.option("multiLine", "true")
            .schema(SCHEMA_PRODUCTS_RAW)
            .json(_juntar_caminho(raw_path, "products.json"))
        )
        df_reviews_raw = sessao.read.schema(SCHEMA_REVIEWS_RAW).json(
            _juntar_caminho(raw_path, "reviews.jsonl")
        )

        # 2. Validação SILVER + QUARENTENA
        df_events_silver, df_events_quar = validar_events(df_events_raw)
        df_products_silver, df_products_quar = validar_products(df_products_raw)
        df_reviews_silver, df_reviews_quar = validar_reviews(df_reviews_raw)

        df_events_silver.cache()
        df_products_silver.cache()

        df_events_silver.repartition(4).write.mode("overwrite").parquet(
            _juntar_caminho(silver_path, "events")
        )
        df_events_quar.coalesce(1).write.mode("overwrite").parquet(
            _juntar_caminho(quarentena_path, "events")
        )

        df_products_silver.coalesce(1).write.mode("overwrite").parquet(
            _juntar_caminho(silver_path, "products")
        )
        df_products_quar.coalesce(1).write.mode("overwrite").parquet(
            _juntar_caminho(quarentena_path, "products")
        )

        df_reviews_silver.repartition(2).write.mode("overwrite").parquet(
            _juntar_caminho(silver_path, "reviews")
        )
        df_reviews_quar.coalesce(1).write.mode("overwrite").parquet(
            _juntar_caminho(quarentena_path, "reviews")
        )

        # 3. Agregação GOLD + duas organizações físicas para benchmark no Athena
        tabelas_gold = construir_tabelas_gold(df_events_silver, df_products_silver)

        tabelas_gold["receita_por_categoria"].coalesce(1).write.mode(
            "overwrite"
        ).parquet(_juntar_caminho(gold_path, "receita_por_categoria"))

        tabelas_gold["funil_por_categoria_marca"].coalesce(1).write.mode(
            "overwrite"
        ).parquet(_juntar_caminho(gold_path, "funil_por_categoria_marca"))

        # Mesma tabela de eventos enriquecidos em 2 organizações físicas distintas:
        # (a) Parquet plano sem particionamento (4 arquivos otimizados);
        # (b) Parquet particionado por event_type e category (1 arquivo por partição).
        df_enriquecido = tabelas_gold["eventos_enriquecidos"].cache()
        df_enriquecido.repartition(4).write.mode("overwrite").parquet(
            _juntar_caminho(gold_path, "eventos_enriquecidos_flat")
        )
        df_enriquecido.repartition("event_type", "category").write.mode(
            "overwrite"
        ).partitionBy("event_type", "category").parquet(
            _juntar_caminho(gold_path, "eventos_enriquecidos_particionado")
        )

        metricas = {
            "silver_events": df_events_silver.count(),
            "quarentena_events": df_events_quar.count(),
            "silver_products": df_products_silver.count(),
            "quarentena_products": df_products_quar.count(),
            "silver_reviews": df_reviews_silver.count(),
            "quarentena_reviews": df_reviews_quar.count(),
            "gold_receita_categorias": tabelas_gold["receita_por_categoria"].count(),
            "gold_funil_linhas": tabelas_gold["funil_por_categoria_marca"].count(),
        }

        print(f"[etl_mercadofacil] Concluído com sucesso: {metricas}")
        return metricas
    finally:
        if gerenciar_spark:
            sessao.stop()


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Job PySpark Medallion (raw -> silver -> gold) da MercadoFacil."
    )
    parser.add_argument("--raw-path", required=True, help="Caminho local ou s3:// da camada raw.")
    parser.add_argument("--silver-path", required=True, help="Caminho local ou s3:// da camada silver.")
    parser.add_argument(
        "--quarentena-path",
        required=True,
        help="Caminho local ou s3:// da pasta de quarentena.",
    )
    parser.add_argument("--gold-path", required=True, help="Caminho local ou s3:// da camada gold.")
    args, _ = parser.parse_known_args(argv)
    return args


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    executar_etl(
        raw_path=args.raw_path,
        silver_path=args.silver_path,
        quarentena_path=args.quarentena_path,
        gold_path=args.gold_path,
    )
    return 0


if __name__ == "__main__":
    main()
