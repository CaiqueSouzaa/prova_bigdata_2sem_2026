"""Estágio ``sql`` — receita por categoria usando Spark SQL e DataFrames.

Carrega ``events.parquet`` e ``products.parquet`` via API estruturada do Spark,
registra visões temporárias e expressa o ``INNER JOIN``, filtragem de compras
(``event_type = 'purchase'``), agregação (``SUM(e.price)``) e ordenação
exclusivamente em **SQL**.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any, List, Tuple
from uuid import uuid4

from src.io_utils import criar_spark_session, escrever_csv, formatar_decimal


def calcular_receita_por_categoria_sql(
    diretorio_entrada: Path, spark: Any | None = None
) -> List[Tuple[str, float]]:
    """Junta ``events.parquet`` e ``products.parquet`` e agrega receita por categoria em SQL."""
    arq_events = diretorio_entrada / "events.parquet"
    arq_products = diretorio_entrada / "products.parquet"
    if not arq_events.is_file():
        raise FileNotFoundError(f"Arquivo obrigatório não encontrado: {arq_events}")
    if not arq_products.is_file():
        raise FileNotFoundError(f"Arquivo obrigatório não encontrado: {arq_products}")

    gerenciar_spark = spark is None
    sessao = spark if spark is not None else criar_spark_session("mercadofacil-sql")
    sufixo = uuid4().hex[:8]
    view_events = f"events_{sufixo}"
    view_products = f"products_{sufixo}"

    try:
        df_events = sessao.read.parquet(str(arq_events))
        df_products = sessao.read.parquet(str(arq_products))
        df_events.createOrReplaceTempView(view_events)
        df_products.createOrReplaceTempView(view_products)

        consulta_sql = f"""
            SELECT
                p.category AS category,
                SUM(e.price) AS revenue
            FROM {view_events} AS e
            INNER JOIN {view_products} AS p
                ON e.product_id = p.product_id
            WHERE e.event_type = 'purchase'
            GROUP BY p.category
            ORDER BY p.category ASC
        """
        df_resultado = sessao.sql(consulta_sql)
        return [
            (str(row["category"]), float(row["revenue"]))
            for row in df_resultado.collect()
        ]
    finally:
        for view in (view_events, view_products):
            try:
                sessao.catalog.dropTempView(view)
            except Exception:  # noqa: BLE001
                pass
        if gerenciar_spark:
            sessao.stop()


def executar(entrada: Path, saida: Path, spark: Any | None = None) -> None:
    """Lê o diretório com Parquets, executa Spark SQL e grava ``revenue_by_category.csv``."""
    if not entrada.is_dir():
        raise NotADirectoryError(
            f"O estágio 'sql' exige um diretório com events.parquet e products.parquet: {entrada}"
        )

    resultados = calcular_receita_por_categoria_sql(entrada, spark=spark)
    linhas = [(cat, formatar_decimal(receita)) for cat, receita in resultados]
    escrever_csv(saida, cabecalho=["category", "revenue"], linhas=linhas)

