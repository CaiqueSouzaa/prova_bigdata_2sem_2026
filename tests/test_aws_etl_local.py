"""Testes locais do job PySpark da camada nuvem (``aws-lab/job/etl_mercadofacil.py``)."""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest


def _carregar_modulo_etl():
    caminho = Path("aws-lab/job/etl_mercadofacil.py")
    spec = importlib.util.spec_from_file_location("etl_mercadofacil", caminho)
    assert spec is not None and spec.loader is not None
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    return modulo


def test_job_etl_local_sobre_amostra_valida(tmp_path: Path) -> None:
    pytest.importorskip("pyspark")
    from src.io_utils import criar_spark_session

    etl = _carregar_modulo_etl()
    spark = criar_spark_session("test-etl-amostra")
    try:
        metricas = etl.executar_etl(
            raw_path=str(Path("data/amostra")),
            silver_path=str(tmp_path / "silver"),
            quarentena_path=str(tmp_path / "quarentena"),
            gold_path=str(tmp_path / "gold"),
            spark=spark,
        )
        assert metricas["silver_events"] == 60
        assert metricas["quarentena_events"] == 0
        assert metricas["silver_products"] == 10
        assert metricas["quarentena_products"] == 0
        assert metricas["silver_reviews"] == 15
        assert metricas["quarentena_reviews"] == 0
        assert metricas["gold_receita_categorias"] == 3

        df_rec = spark.read.parquet(str(tmp_path / "gold/receita_por_categoria"))
        linhas = [(r["category"], f"{r['revenue']:.2f}") for r in df_rec.orderBy("category").collect()]
        assert linhas == [
            ("eletronicos", "679.58"),
            ("livros", "885.52"),
            ("moda", "251.16"),
        ]
    finally:
        spark.stop()


def test_job_etl_local_rejeita_dados_sujos_para_quarentena(tmp_path: Path) -> None:
    pytest.importorskip("pyspark")
    from src.io_utils import criar_spark_session

    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()

    # Injeta propositalmente 1 válido + 5 tipos de defeitos (nulo, tipo, domínio, preço, duplicata)
    eventos_sujos = [
        {"event_id": "e1", "user_id": 1001, "product_id": 2000, "event_type": "purchase", "price": 100.0, "ts": 1704067200},
        {"event_id": "e1", "user_id": 1001, "product_id": 2000, "event_type": "purchase", "price": 100.0, "ts": 1704067260},  # duplicata
        {"event_id": "e2", "user_id": None, "product_id": 2000, "event_type": "view", "price": 50.0, "ts": 1704067200},  # nulo
        {"event_id": "e3", "user_id": 1002, "product_id": 2000, "event_type": "click", "price": 50.0, "ts": 1704067200},  # domínio
        {"event_id": "e4", "user_id": 1002, "product_id": 2000, "event_type": "purchase", "price": -10.0, "ts": 1704067200},  # preço <= 0
        {"event_id": "e5", "user_id": "abc", "product_id": 2000, "event_type": "view", "price": 50.0, "ts": 1704067200},  # tipo inválido
    ]
    (raw_dir / "events.jsonl").write_text(
        "\n".join(json.dumps(e) for e in eventos_sujos) + "\n", encoding="utf-8"
    )

    produtos = [
        {"product_id": 2000, "category": "eletronicos", "brand": "acme", "price": 100.0, "title": "super fone acme"},
        {"product_id": 2000, "category": "eletronicos", "brand": "acme", "price": 100.0, "title": "duplicado"},
        {"product_id": 2001, "category": "moda", "brand": "acme", "price": 0.0, "title": "preco zero"},
    ]
    (raw_dir / "products.json").write_text(json.dumps(produtos), encoding="utf-8")

    reviews = [
        {"review_id": "r1", "product_id": 2000, "rating": 5, "text": "otimo"},
        {"review_id": "r2", "product_id": 2000, "rating": 9, "text": "fora do dominio"},
    ]
    (raw_dir / "reviews.jsonl").write_text(
        "\n".join(json.dumps(r) for r in reviews) + "\n", encoding="utf-8"
    )

    etl = _carregar_modulo_etl()
    spark = criar_spark_session("test-etl-sujo")
    try:
        metricas = etl.executar_etl(
            raw_path=str(raw_dir),
            silver_path=str(tmp_path / "silver"),
            quarentena_path=str(tmp_path / "quarentena"),
            gold_path=str(tmp_path / "gold"),
            spark=spark,
        )
        assert metricas["silver_events"] == 1
        assert metricas["quarentena_events"] == 5
        assert metricas["silver_products"] == 1
        assert metricas["quarentena_products"] == 2
        assert metricas["silver_reviews"] == 1
        assert metricas["quarentena_reviews"] == 1

        motivos_evt = {
            r["motivo_rejeicao"]
            for r in spark.read.parquet(str(tmp_path / "quarentena/events")).collect()
        }
        assert {
            "event_id_duplicado",
            "campo_obrigatorio_nulo",
            "event_type_fora_do_dominio",
            "preco_invalido",
            "tipo_invalido",
        }.issubset(motivos_evt)
    finally:
        spark.stop()

