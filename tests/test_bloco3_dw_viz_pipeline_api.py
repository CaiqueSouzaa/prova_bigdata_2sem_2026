"""Testes dos estágios do Bloco 3: ``dw``, ``viz``, ``pipeline`` e ``api``."""
from __future__ import annotations

import json
import threading
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Tuple

import pytest

from src.cli import executar_cli
from src.stages.api import criar_servidor

AMOSTRA_DIR = Path("data/amostra")


def _http_request(
    url: str, method: str = "GET"
) -> Tuple[int, str, Any]:
    req = urllib.request.Request(url, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, raw, json.loads(raw)
    except urllib.error.HTTPError as err:
        raw = err.read().decode("utf-8")
        return err.code, raw, json.loads(raw)


# ---------------------------------------------------------------------------
# Testes: dw (Data Warehouse — Top 5 categorias com ROW_NUMBER SQL)
# ---------------------------------------------------------------------------


def test_dw_top_5_desempate_e_limite(tmp_path: Path) -> None:
    entrada = tmp_path / "revenue_by_category.csv"
    entrada.write_text(
        "\n".join(
            [
                "category,revenue",
                "zeta,100.00",
                "alfa,100.00",
                "moda,250.50",
                "casa,50.00",
                "esporte,300.00",
                "livros,75.00",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    saida = tmp_path / "top_categories.csv"
    assert executar_cli(["dw", "--input", str(entrada), "--output", str(saida)]) == 0

    bruto = saida.read_bytes()
    assert b"\r\n" not in bruto
    assert bruto.decode("utf-8").splitlines() == [
        "category,revenue,rank",
        "esporte,300.00,1",
        "moda,250.50,2",
        "alfa,100.00,3",
        "zeta,100.00,4",
        "livros,75.00,5",
    ]


def test_dw_menos_de_5_categorias(tmp_path: Path) -> None:
    entrada = tmp_path / "revenue_by_category.csv"
    entrada.write_text(
        "category,revenue\neletronicos,679.58\nlivros,885.52\nmoda,251.16\n",
        encoding="utf-8",
    )
    saida = tmp_path / "top_categories.csv"
    assert executar_cli(["dw", "--input", str(entrada), "--output", str(saida)]) == 0
    assert saida.read_text(encoding="utf-8").splitlines() == [
        "category,revenue,rank",
        "livros,885.52,1",
        "eletronicos,679.58,2",
        "moda,251.16,3",
    ]


# ---------------------------------------------------------------------------
# Testes: viz (Dataset de dashboard com pct_share)
# ---------------------------------------------------------------------------


def test_viz_pct_share_sobre_amostra(tmp_path: Path) -> None:
    entrada = tmp_path / "top_categories.csv"
    entrada.write_text(
        "category,revenue,rank\nlivros,885.52,1\neletronicos,679.58,2\nmoda,251.16,3\n",
        encoding="utf-8",
    )
    saida = tmp_path / "dashboard_dataset.csv"
    assert executar_cli(["viz", "--input", str(entrada), "--output", str(saida)]) == 0

    bruto = saida.read_bytes()
    assert b"\r\n" not in bruto
    assert bruto.decode("utf-8").splitlines() == [
        "category,revenue,rank,pct_share",
        "livros,885.52,1,48.76",
        "eletronicos,679.58,2,37.42",
        "moda,251.16,3,13.83",
    ]


def test_viz_entrada_vazia(tmp_path: Path) -> None:
    entrada = tmp_path / "vazio.csv"
    entrada.write_text("category,revenue,rank\n", encoding="utf-8")
    saida = tmp_path / "dashboard_dataset.csv"
    assert executar_cli(["viz", "--input", str(entrada), "--output", str(saida)]) == 0
    assert saida.read_bytes() == b"category,revenue,rank,pct_share\n"


# ---------------------------------------------------------------------------
# Testes: pipeline (orquestração ponta a ponta)
# ---------------------------------------------------------------------------


def test_pipeline_cli_sobre_amostra(tmp_path: Path) -> None:
    pytest.importorskip("pyspark")
    pytest.importorskip("sklearn")
    saida = tmp_path / "pipeline_summary.json"
    codigo = executar_cli(
        [
            "pipeline",
            "--input",
            str(AMOSTRA_DIR),
            "--output",
            str(saida),
        ]
    )
    assert codigo == 0

    bruto = saida.read_bytes()
    assert b"\r\n" not in bruto
    dados = json.loads(bruto.decode("utf-8"))

    chaves_esperadas = [
        "categorias_ranqueadas",
        "event_counts",
        "ml_accuracy",
        "products_por_categoria",
        "sentiment_counts",
        "top_category",
        "usuarios_com_receita",
    ]
    assert list(dados.keys()) == chaves_esperadas
    assert dados == {
        "categorias_ranqueadas": ["livros", "eletronicos", "moda"],
        "event_counts": {"add_to_cart": 14, "purchase": 6, "view": 40},
        "ml_accuracy": 0.9444,
        "products_por_categoria": {"eletronicos": 4, "livros": 3, "moda": 3},
        "sentiment_counts": {"neg": 10, "neu": 3, "pos": 2},
        "top_category": "livros",
        "usuarios_com_receita": 6,
    }


# ---------------------------------------------------------------------------
# Testes: api (serviço HTTP real, endpoints, erros 404/405 e concorrência)
# ---------------------------------------------------------------------------


@pytest.fixture()
def diretorio_api(tmp_path: Path) -> Path:
    (tmp_path / "revenue_by_category.csv").write_text(
        "category,revenue\neletronicos,679.58\nlivros,885.52\nmoda,251.16\n",
        encoding="utf-8",
    )
    (tmp_path / "top_categories.csv").write_text(
        "category,revenue,rank\nlivros,885.52,1\neletronicos,679.58,2\nmoda,251.16,3\n",
        encoding="utf-8",
    )
    (tmp_path / "dashboard_dataset.csv").write_text(
        "category,revenue,rank,pct_share\n"
        "livros,885.52,1,48.76\n"
        "eletronicos,679.58,2,37.42\n"
        "moda,251.16,3,13.83\n",
        encoding="utf-8",
    )
    resumo = {
        "categorias_ranqueadas": ["livros", "eletronicos", "moda"],
        "event_counts": {"add_to_cart": 14, "purchase": 6, "view": 40},
        "ml_accuracy": 0.9444,
        "products_por_categoria": {"eletronicos": 4, "livros": 3, "moda": 3},
        "sentiment_counts": {"neg": 10, "neu": 3, "pos": 2},
        "top_category": "livros",
        "usuarios_com_receita": 6,
    }
    (tmp_path / "pipeline_summary.json").write_text(
        json.dumps(resumo, ensure_ascii=False, sort_keys=True),
        encoding="utf-8",
    )
    return tmp_path


@pytest.fixture()
def url_api(diretorio_api: Path):
    servidor = criar_servidor(diretorio_api, host="127.0.0.1", porta=0)
    porta = servidor.server_address[1]
    thread = threading.Thread(target=servidor.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{porta}"
    finally:
        servidor.shutdown()
        servidor.server_close()
        thread.join(timeout=5)


def test_api_endpoints_principais_e_contratos(url_api: str) -> None:
    # GET /health
    status, _, body = _http_request(f"{url_api}/health")
    assert status == 200
    assert body == {"status": "ok"}

    # GET /receita-por-categoria
    status, _, body = _http_request(f"{url_api}/receita-por-categoria")
    assert status == 200
    assert body == [
        {"category": "eletronicos", "revenue": "679.58"},
        {"category": "livros", "revenue": "885.52"},
        {"category": "moda", "revenue": "251.16"},
    ]

    # GET /receita-por-categoria/{categoria}
    status, _, body = _http_request(f"{url_api}/receita-por-categoria/livros")
    assert status == 200
    assert body == {"category": "livros", "revenue": "885.52"}

    # GET /top-categorias
    status, raw_top, body = _http_request(f"{url_api}/top-categorias")
    assert status == 200
    assert body == [
        {"category": "livros", "pct_share": "48.76", "rank": 1, "revenue": "885.52"},
        {"category": "eletronicos", "pct_share": "37.42", "rank": 2, "revenue": "679.58"},
        {"category": "moda", "pct_share": "13.83", "rank": 3, "revenue": "251.16"},
    ]
    assert all(type(item["rank"]) is int for item in body)
    assert all(isinstance(item["revenue"], str) and isinstance(item["pct_share"], str) for item in body)
    # Verifica chaves ordenadas na serialização JSON
    primeiro_chaves = list(json.loads(raw_top)[0].keys())
    assert primeiro_chaves == ["category", "pct_share", "rank", "revenue"]

    # GET /resumo
    status, raw_resumo, body = _http_request(f"{url_api}/resumo")
    assert status == 200
    assert body["top_category"] == "livros"
    assert list(json.loads(raw_resumo).keys()) == sorted(body.keys())


def test_api_erros_404_e_405(url_api: str) -> None:
    status, _, body = _http_request(f"{url_api}/receita-por-categoria/nao_existe")
    assert status == 404
    assert "erro" in body

    status, _, body = _http_request(f"{url_api}/rota-inexistente")
    assert status == 404
    assert "erro" in body

    for metodo in ("POST", "PUT", "DELETE", "PATCH"):
        status, _, body = _http_request(f"{url_api}/health", method=metodo)
        assert status == 405
        assert "erro" in body


def test_api_requisicoes_concorrentes(url_api: str) -> None:
    caminhos = [
        "/health",
        "/receita-por-categoria",
        "/receita-por-categoria/eletronicos",
        "/top-categorias",
        "/resumo",
    ] * 4

    with ThreadPoolExecutor(max_workers=8) as pool:
        respostas = list(pool.map(lambda p: _http_request(f"{url_api}{p}"), caminhos))

    assert all(status == 200 for status, _, _ in respostas)


def test_api_falha_quando_falta_arquivo_obrigatorio(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        criar_servidor(tmp_path, host="127.0.0.1", porta=0)

