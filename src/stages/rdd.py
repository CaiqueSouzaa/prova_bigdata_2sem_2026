"""Estágio ``rdd`` — receita por usuário usando exclusivamente a API Spark RDD.

Utiliza a abstração distribuída de mais baixo nível do Apache Spark
(``SparkContext.textFile`` e transformações/ações explícitas em RDD:
``filter`` → ``map`` → ``filter`` → ``map`` → ``reduceByKey`` → ``sortByKey`` → ``collect``),
sem recorrer à API estruturada de DataFrames ou Spark SQL.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, List, Tuple

from src.io_utils import criar_spark_session, escrever_csv, formatar_decimal


def calcular_receita_por_usuario_rdd(
    entrada: Path, spark: Any | None = None
) -> List[Tuple[int, float]]:
    """Calcula a soma de ``price`` de eventos ``purchase`` por ``user_id`` via Spark RDD."""
    gerenciar_spark = spark is None
    sessao = spark if spark is not None else criar_spark_session("mercadofacil-rdd")
    try:
        sc = sessao.sparkContext
        rdd_linhas = sc.textFile(str(entrada))
        rdd_receita = (
            rdd_linhas.filter(lambda linha: bool(linha and linha.strip()))
            .map(json.loads)
            .filter(lambda evento: evento.get("event_type") == "purchase")
            .map(lambda evento: (int(evento["user_id"]), float(evento["price"])))
            .reduceByKey(lambda acumulado, valor: acumulado + valor)
            .sortByKey(ascending=True)
        )
        return [(int(uid), float(receita)) for uid, receita in rdd_receita.collect()]
    finally:
        if gerenciar_spark:
            sessao.stop()


def executar(entrada: Path, saida: Path, spark: Any | None = None) -> None:
    """Lê ``events.jsonl`` via Spark RDD e grava ``revenue_by_user.csv``."""
    if not entrada.exists():
        raise FileNotFoundError(f"Entrada inexistente para rdd: {entrada}")

    resultados = calcular_receita_por_usuario_rdd(entrada, spark=spark)
    linhas = [(uid, formatar_decimal(receita)) for uid, receita in resultados]
    escrever_csv(saida, cabecalho=["user_id", "revenue"], linhas=linhas)

