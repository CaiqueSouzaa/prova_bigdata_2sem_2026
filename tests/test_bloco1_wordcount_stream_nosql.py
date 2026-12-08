"""Testes dos estágios do Bloco 1: ``wordcount``, ``stream`` e ``nosql``."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from src.cli import executar_cli
from src.stages.nosql import (
    CAMPOS_PRODUTO,
    ColecaoDocumentosNoSQL,
    parse_catalogo,
    print_catalogo,
)
from src.stages.wordcount import (
    dividir_em_particoes,
    executar_mapreduce,
    fase_combiner,
    fase_map,
    fase_reduce,
    fase_shuffle_e_sort,
)

AMOSTRA_DIR = Path("data/amostra")


# ---------------------------------------------------------------------------
# Testes: wordcount (MapReduce explícito)
# ---------------------------------------------------------------------------


def test_wordcount_etapas_mapreduce_explicitas() -> None:
    linhas = ["Mega Fone acme", "mega fone acme", "acme"]
    particoes = dividir_em_particoes(linhas, num_particoes=2)
    assert len(particoes) == 2

    mapeados = [fase_combiner(fase_map(p)) for p in particoes]
    agrupados = fase_shuffle_e_sort(mapeados)
    assert "Mega" in agrupados and "mega" in agrupados  # preserva maiúsculas/minúsculas

    reduzidos = [fase_reduce(k, v) for k, v in agrupados.items()]
    assert dict(reduzidos)["acme"] == 3


def test_wordcount_ordenacao_e_empate() -> None:
    resultado = executar_mapreduce(["b a c", "c b", "d"])
    assert resultado == [("b", 2), ("c", 2), ("a", 1), ("d", 1)]


def test_wordcount_cli_sobre_amostra(tmp_path: Path) -> None:
    saida = tmp_path / "wordcount.csv"
    codigo = executar_cli(
        [
            "wordcount",
            "--input",
            str(AMOSTRA_DIR / "titles.txt"),
            "--output",
            str(saida),
        ]
    )
    assert codigo == 0

    bruto = saida.read_bytes()
    assert b"\r\n" not in bruto
    linhas = bruto.decode("utf-8").splitlines()
    assert linhas[0] == "word,count"
    assert linhas[1:] == [
        "premium,4",
        "umbrella,4",
        "camiseta,3",
        "livro,3",
        "tenis,3",
        "ultra,3",
        "acme,2",
        "globex,2",
        "basico,1",
        "initech,1",
        "mega,1",
        "monitor,1",
        "soylent,1",
        "super,1",
    ]


# ---------------------------------------------------------------------------
# Testes: nosql (modelo orientado a documentos + round-trip obrigatório)
# ---------------------------------------------------------------------------

_texto_simples = st.text(
    alphabet=st.characters(blacklist_categories=("Cs",), min_codepoint=32, max_codepoint=255),
    min_size=1,
    max_size=30,
)

_produto_estrategia = st.fixed_dictionaries(
    {
        # Mistura int e str numérica para provar normalização para int
        "product_id": st.one_of(
            st.integers(min_value=1, max_value=10_000_000),
            st.integers(min_value=1, max_value=10_000_000).map(str),
        ),
        "category": _texto_simples,
        "brand": _texto_simples,
        # Mistura int, float e str numérica para provar normalização para float
        "price": st.one_of(
            st.floats(min_value=0.01, max_value=100_000.0, allow_nan=False, allow_infinity=False),
            st.integers(min_value=1, max_value=10_000),
            st.floats(min_value=0.01, max_value=10_000.0, allow_nan=False, allow_infinity=False)
            .map(lambda v: f"{v:.2f}"),
        ),
        "title": _texto_simples,
    }
)


@given(produtos=st.lists(_produto_estrategia, min_size=0, max_size=25))
@settings(max_examples=80)
def test_nosql_propriedade_round_trip(produtos: List[Dict[str, Any]]) -> None:
    """Prova parse(print(parse(x))) == parse(x), tipos normalizados e ordem de campos."""
    # Embaralha propositalmente a ordem das chaves na entrada bruta JSON.
    invertidos = [
        {k: p[k] for k in reversed(list(p.keys()))}
        for p in produtos
    ]
    entrada_json = json.dumps(invertidos, ensure_ascii=False)

    primeiro_parse = parse_catalogo(entrada_json)
    impresso = print_catalogo(primeiro_parse)
    segundo_parse = parse_catalogo(impresso)

    assert segundo_parse == primeiro_parse
    for doc in primeiro_parse:
        assert type(doc["product_id"]) is int
        assert type(doc["price"]) is float
        assert tuple(doc.keys())[:5] == CAMPOS_PRODUTO


def test_nosql_round_trip_amostra() -> None:
    texto = (AMOSTRA_DIR / "products.json").read_text(encoding="utf-8")
    parseado = parse_catalogo(texto)
    assert parse_catalogo(print_catalogo(parseado)) == parseado
    assert all(tuple(d.keys()) == CAMPOS_PRODUTO for d in parseado)


def test_nosql_colecao_indice_e_agregacao() -> None:
    colecao = ColecaoDocumentosNoSQL("catalogo_teste")
    colecao.criar_indice("category")
    colecao.inserir_muitos(
        [
            {"product_id": 1, "category": "moda", "brand": "a", "price": 10.0, "title": "x"},
            {"product_id": 2, "category": "casa", "brand": "b", "price": 20.0, "title": "y"},
            {"product_id": 3, "category": "moda", "brand": "a", "price": 30.0, "title": "z"},
        ]
    )
    assert len(colecao.buscar({"category": "moda"})) == 2

    res = colecao.agregar(
        [
            {"$match": {"brand": "a"}},
            {"$group": {"_id": "$category", "total": {"$sum": 1}}},
            {"$sort": {"_id": 1}},
        ]
    )
    assert res == [{"_id": "moda", "total": 2}]


def test_nosql_cli_sobre_amostra(tmp_path: Path) -> None:
    saida = tmp_path / "catalog_query.json"
    codigo = executar_cli(
        [
            "nosql",
            "--input",
            str(AMOSTRA_DIR / "products.json"),
            "--output",
            str(saida),
        ]
    )
    assert codigo == 0

    bruto = saida.read_bytes()
    assert b"\r\n" not in bruto
    dados = json.loads(bruto.decode("utf-8"))
    assert list(dados.keys()) == ["eletronicos", "livros", "moda"]
    assert dados == {"eletronicos": 4, "livros": 3, "moda": 3}


# ---------------------------------------------------------------------------
# Testes: stream (Spark Structured Streaming)
# ---------------------------------------------------------------------------


def test_stream_cli_sobre_amostra(tmp_path: Path) -> None:
    pytest.importorskip("pyspark")
    saida = tmp_path / "event_counts.csv"
    codigo = executar_cli(
        [
            "stream",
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
        "event_type,count",
        "add_to_cart,14",
        "purchase,6",
        "view,40",
    ]


def test_stream_arquivo_vazio(tmp_path: Path) -> None:
    pytest.importorskip("pyspark")
    vazio = tmp_path / "vazio.jsonl"
    vazio.write_text("", encoding="utf-8")
    saida = tmp_path / "event_counts.csv"

    codigo = executar_cli(
        ["stream", "--input", str(vazio), "--output", str(saida)]
    )
    assert codigo == 0
    assert saida.read_bytes() == b"event_type,count\n"

