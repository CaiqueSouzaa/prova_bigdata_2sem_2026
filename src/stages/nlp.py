"""Estágio ``nlp`` — tokenização e análise de sentimento por léxico controlado.

Para cada avaliação em ``reviews.jsonl``:
- ``tokens`` = quantidade de tokens de ``text`` separados por espaço em branco;
- ``sentiment`` = ``pos`` se contagem de positivos > negativos, ``neg`` se
  negativos > positivos, ou ``neu`` em caso de empate (inclusive 0 a 0);
- Saída ordenada por ``review_id`` crescente em ``sentiment.csv``.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import FrozenSet, List, Tuple

from src.io_utils import escrever_csv

LEXICO_POSITIVO: FrozenSet[str] = frozenset(
    "excelente adorei recomendo otima rapida satisfeito perfeito "
    "funcionou bem gostei muito bastante super qualidade".split()
)

LEXICO_NEGATIVO: FrozenSet[str] = frozenset(
    "pessimo quebrou nao ruim defeito horrivel decepcionado fraco perda".split()
)


def classificar_texto(texto: str) -> Tuple[int, str]:
    """Tokeniza ``texto`` por espaço em branco e classifica o sentimento via léxico."""
    tokens = texto.split()
    qtd_tokens = len(tokens)
    positivos = sum(1 for token in tokens if token.lower() in LEXICO_POSITIVO)
    negativos = sum(1 for token in tokens if token.lower() in LEXICO_NEGATIVO)

    if positivos > negativos:
        sentimento = "pos"
    elif negativos > positivos:
        sentimento = "neg"
    else:
        sentimento = "neu"
    return qtd_tokens, sentimento


def analisar_reviews(entrada: Path) -> List[Tuple[str, int, str]]:
    """Processa ``reviews.jsonl`` e retorna lista ordenada de ``(review_id, tokens, sentiment)``."""
    resultados: List[Tuple[str, int, str]] = []
    with entrada.open("r", encoding="utf-8") as fh:
        for linha in fh:
            conteudo = linha.strip()
            if not conteudo:
                continue
            registro = json.loads(conteudo)
            review_id = str(registro["review_id"])
            texto = str(registro.get("text", ""))
            qtd_tokens, sentimento = classificar_texto(texto)
            resultados.append((review_id, qtd_tokens, sentimento))

    resultados.sort(key=lambda item: item[0])
    return resultados


def executar(entrada: Path, saida: Path) -> None:
    """Lê ``reviews.jsonl``, classifica sentimento e grava ``sentiment.csv``."""
    if not entrada.is_file():
        raise FileNotFoundError(f"Arquivo de entrada inválido para nlp: {entrada}")

    resultados = analisar_reviews(entrada)
    escrever_csv(
        saida,
        cabecalho=["review_id", "tokens", "sentiment"],
        linhas=resultados,
    )

