"""Testes dos estágios do Bloco 2: ``rdd``, ``sql``, ``ml`` e ``nlp``."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from src.cli import executar_cli
from src.stages.ml import FEATURES_ORDENADAS
from src.stages.nlp import classificar_texto

AMOSTRA_DIR = Path("data/amostra")


# ---------------------------------------------------------------------------
# Testes: rdd (Spark RDD — API de baixo nível)
# ---------------------------------------------------------------------------


def test_rdd_cli_sobre_amostra(tmp_path: Path) -> None:
    pytest.importorskip("pyspark")
    saida = tmp_path / "revenue_by_user.csv"
    codigo = executar_cli(
        [
            "rdd",
            "--input",
            str(AMOSTRA_DIR / "events.jsonl"),
            "--output",
            str(saida),
        ]
    )
    assert codigo == 0

    bruto = saida.read_bytes()
    assert b"\r\n" not in bruto
    linhas = bruto.decode("utf-8").splitlines()
    assert linhas == [
        "user_id,revenue",
        "1000,365.40",
        "1014,126.41",
        "1024,124.75",
        "1029,401.43",
        "1038,520.12",
        "1049,278.15",
    ]


def test_rdd_ordenacao_numerica_e_filtro_purchase(tmp_path: Path) -> None:
    pytest.importorskip("pyspark")
    arq = tmp_path / "events.jsonl"
    arq.write_text(
        "\n".join(
            [
                json.dumps({"event_id": "1", "user_id": 100, "product_id": 1, "event_type": "purchase", "price": 10.5, "ts": 1}),
                json.dumps({"event_id": "2", "user_id": 20, "product_id": 1, "event_type": "purchase", "price": 5.0, "ts": 2}),
                json.dumps({"event_id": "3", "user_id": 20, "product_id": 1, "event_type": "purchase", "price": 2.25, "ts": 3}),
                json.dumps({"event_id": "4", "user_id": 9, "product_id": 1, "event_type": "view", "price": 999.0, "ts": 4}),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    saida = tmp_path / "out.csv"
    assert executar_cli(["rdd", "--input", str(arq), "--output", str(saida)]) == 0
    assert saida.read_text(encoding="utf-8").splitlines() == [
        "user_id,revenue",
        "20,7.25",
        "100,10.50",
    ]


# ---------------------------------------------------------------------------
# Testes: sql (Spark SQL e DataFrames)
# ---------------------------------------------------------------------------


def test_sql_cli_sobre_amostra(tmp_path: Path) -> None:
    pytest.importorskip("pyspark")
    saida = tmp_path / "revenue_by_category.csv"
    codigo = executar_cli(
        [
            "sql",
            "--input",
            str(AMOSTRA_DIR),
            "--output",
            str(saida),
        ]
    )
    assert codigo == 0

    bruto = saida.read_bytes()
    assert b"\r\n" not in bruto
    linhas = bruto.decode("utf-8").splitlines()
    assert linhas == [
        "category,revenue",
        "eletronicos,679.58",
        "livros,885.52",
        "moda,251.16",
    ]


def test_sql_falha_quando_entrada_nao_e_diretorio(tmp_path: Path) -> None:
    pytest.importorskip("pyspark")
    arq = tmp_path / "arquivo.txt"
    arq.write_text("x\n", encoding="utf-8")
    codigo = executar_cli(
        ["sql", "--input", str(arq), "--output", str(tmp_path / "out.csv")]
    )
    assert codigo != 0


# ---------------------------------------------------------------------------
# Testes: ml (DecisionTreeClassifier reprodutível sem leakage)
# ---------------------------------------------------------------------------


def test_ml_nao_usa_event_type_idx() -> None:
    assert FEATURES_ORDENADAS == ("price", "price_ratio", "user_bucket")
    assert "event_type_idx" not in FEATURES_ORDENADAS


def test_ml_cli_sobre_amostra(tmp_path: Path) -> None:
    pytest.importorskip("sklearn")
    pytest.importorskip("pyarrow")
    saida_1 = tmp_path / "ml_metrics_1.json"
    saida_2 = tmp_path / "ml_metrics_2.json"

    assert (
        executar_cli(
            [
                "ml",
                "--input",
                str(AMOSTRA_DIR / "features.parquet"),
                "--output",
                str(saida_1),
            ]
        )
        == 0
    )
    assert (
        executar_cli(
            [
                "ml",
                "--input",
                str(AMOSTRA_DIR / "features.parquet"),
                "--output",
                str(saida_2),
            ]
        )
        == 0
    )

    bruto = saida_1.read_bytes()
    assert b"\r\n" not in bruto
    assert bruto == saida_2.read_bytes()  # 100% determinístico

    dados = json.loads(bruto.decode("utf-8"))
    assert list(dados.keys()) == ["accuracy"]
    assert isinstance(dados["accuracy"], float)
    assert 0.0 <= dados["accuracy"] <= 1.0
    assert round(dados["accuracy"], 4) == dados["accuracy"]


# ---------------------------------------------------------------------------
# Testes: nlp (tokenização e sentimento por léxico)
# ---------------------------------------------------------------------------


def test_nlp_classificar_texto_regras_e_empate() -> None:
    assert classificar_texto("produto excelente adorei") == (3, "pos")
    assert classificar_texto("pessimo quebrou rapido nao recomendo") == (5, "neg")
    assert classificar_texto("nao recomendo") == (2, "neu")  # 1 neg vs 1 pos -> empate
    assert classificar_texto("produto ok dentro do esperado") == (5, "neu")  # 0 vs 0
    assert classificar_texto("") == (0, "neu")


def test_nlp_cli_sobre_amostra(tmp_path: Path) -> None:
    saida = tmp_path / "sentiment.csv"
    codigo = executar_cli(
        [
            "nlp",
            "--input",
            str(AMOSTRA_DIR / "reviews.jsonl"),
            "--output",
            str(saida),
        ]
    )
    assert codigo == 0

    bruto = saida.read_bytes()
    assert b"\r\n" not in bruto
    linhas = bruto.decode("utf-8").splitlines()
    assert linhas[0] == "review_id,tokens,sentiment"
    assert len(linhas) == 16  # cabeçalho + 15 reviews
    assert linhas[1] == "rev-000000000000,6,neg"
    assert linhas[2] == "rev-000000000001,6,neu"
    assert linhas[3] == "rev-000000000002,5,pos"
    assert linhas[4] == "rev-000000000003,5,neg"
    assert linhas[15] == "rev-000000000014,5,pos"

    contagem = {"neg": 0, "neu": 0, "pos": 0}
    for linha in linhas[1:]:
        sentimento = linha.split(",")[2]
        contagem[sentimento] += 1
    assert contagem == {"neg": 10, "neu": 3, "pos": 2}

