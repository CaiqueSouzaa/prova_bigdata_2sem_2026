"""Estágio ``pipeline`` — orquestração ponta a ponta dos estágios analíticos.

Recebe o diretório bruto com os arquivos da MercadoFacil, executa internamente
os estágios anteriores compartilhando uma única ``SparkSession`` para eficiência
e grava ``pipeline_summary.json`` com exatamente as 7 chaves exigidas.
"""
from __future__ import annotations

import csv
import json
import tempfile
from pathlib import Path
from typing import Any, Dict, List

from src.io_utils import criar_spark_session, escrever_json
from src.stages import dw, ml, nlp, nosql, rdd, sql, stream, viz, wordcount


def executar_pipeline_integrado(diretorio_entrada: Path) -> Dict[str, Any]:
    """Executa os estágios em cadeia sobre ``diretorio_entrada`` e retorna o resumo."""
    obrigatorios = (
        "events.jsonl",
        "events.parquet",
        "products.json",
        "products.parquet",
        "reviews.jsonl",
        "features.parquet",
    )
    faltantes = [
        nome for nome in obrigatorios if not (diretorio_entrada / nome).is_file()
    ]
    if faltantes:
        raise FileNotFoundError(
            f"Arquivos obrigatórios ausentes em {diretorio_entrada}: {faltantes}"
        )

    sessao = criar_spark_session("mercadofacil-pipeline")
    try:
        with tempfile.TemporaryDirectory(prefix="mercadofacil_pipeline_") as tmp:
            tmp_dir = Path(tmp)

            # Execução dos estágios anteriores em sequência lógica.
            arq_titles = diretorio_entrada / "titles.txt"
            if arq_titles.is_file():
                wordcount.executar(arq_titles, tmp_dir / "wordcount.csv")

            arq_stream = tmp_dir / "event_counts.csv"
            stream.executar(
                diretorio_entrada / "events.jsonl", arq_stream, spark=sessao
            )

            arq_nosql = tmp_dir / "catalog_query.json"
            nosql.executar(diretorio_entrada / "products.json", arq_nosql)

            arq_rdd = tmp_dir / "revenue_by_user.csv"
            rdd.executar(diretorio_entrada / "events.jsonl", arq_rdd, spark=sessao)

            arq_sql = tmp_dir / "revenue_by_category.csv"
            sql.executar(diretorio_entrada, arq_sql, spark=sessao)

            arq_ml = tmp_dir / "ml_metrics.json"
            ml.executar(diretorio_entrada / "features.parquet", arq_ml)

            arq_nlp = tmp_dir / "sentiment.csv"
            nlp.executar(diretorio_entrada / "reviews.jsonl", arq_nlp)

            arq_dw = tmp_dir / "top_categories.csv"
            dw.executar(arq_sql, arq_dw)

            arq_viz = tmp_dir / "dashboard_dataset.csv"
            viz.executar(arq_dw, arq_viz)

            # Leitura e consolidação das saídas intermediárias.
            event_counts: Dict[str, int] = {}
            with arq_stream.open("r", encoding="utf-8", newline="") as fh:
                for linha in csv.DictReader(fh):
                    event_counts[str(linha["event_type"])] = int(linha["count"])

            products_por_categoria: Dict[str, int] = json.loads(
                arq_nosql.read_text(encoding="utf-8")
            )

            with arq_rdd.open("r", encoding="utf-8", newline="") as fh:
                usuarios_com_receita = sum(1 for _ in csv.DictReader(fh))

            categorias_ranqueadas: List[str] = []
            with arq_dw.open("r", encoding="utf-8", newline="") as fh:
                linhas_dw = sorted(
                    csv.DictReader(fh), key=lambda r: int(r["rank"])
                )
                categorias_ranqueadas = [str(r["category"]) for r in linhas_dw]

            top_category = categorias_ranqueadas[0] if categorias_ranqueadas else None

            ml_metrics = json.loads(arq_ml.read_text(encoding="utf-8"))
            ml_accuracy = float(ml_metrics["accuracy"])

            sentiment_counts: Dict[str, int] = {"neg": 0, "neu": 0, "pos": 0}
            with arq_nlp.open("r", encoding="utf-8", newline="") as fh:
                for linha in csv.DictReader(fh):
                    sentimento = str(linha["sentiment"])
                    if sentimento in sentiment_counts:
                        sentiment_counts[sentimento] += 1

            return {
                "categorias_ranqueadas": categorias_ranqueadas,
                "event_counts": event_counts,
                "ml_accuracy": ml_accuracy,
                "products_por_categoria": products_por_categoria,
                "sentiment_counts": sentiment_counts,
                "top_category": top_category,
                "usuarios_com_receita": usuarios_com_receita,
            }
    finally:
        sessao.stop()


def executar(entrada: Path, saida: Path) -> None:
    """Executa o pipeline integrado sobre o diretório bruto e grava ``pipeline_summary.json``."""
    if not entrada.is_dir():
        raise NotADirectoryError(
            f"O estágio 'pipeline' exige um diretório bruto em --input: {entrada}"
        )

    resumo = executar_pipeline_integrado(entrada)
    escrever_json(saida, resumo)

