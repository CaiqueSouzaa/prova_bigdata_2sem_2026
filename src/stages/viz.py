"""Estágio ``viz`` — preparação do dataset agregado para dashboard.

Lê ``top_categories.csv`` (saída do estágio ``dw``), calcula a participação
percentual ``pct_share = revenue / soma_revenue * 100`` com exatamente 2 casas
decimais e grava ``dashboard_dataset.csv`` ordenado por ``rank`` crescente.
"""
from __future__ import annotations

import csv
from pathlib import Path
from typing import List, Tuple

from src.io_utils import escrever_csv, formatar_decimal


def construir_dataset_dashboard(
    entrada: Path,
) -> List[Tuple[str, float, int, float]]:
    """Calcula ``pct_share`` sobre o total de receita de ``top_categories.csv``."""
    registros: List[Tuple[str, float, int]] = []
    with entrada.open("r", encoding="utf-8", newline="") as fh:
        leitor = csv.DictReader(fh)
        for linha in leitor:
            categoria = str(linha["category"]).strip()
            receita = float(linha["revenue"])
            rank = int(linha["rank"])
            registros.append((categoria, receita, rank))

    registros.sort(key=lambda item: item[2])
    receita_total = sum(item[1] for item in registros)

    saida: List[Tuple[str, float, int, float]] = []
    for categoria, receita, rank in registros:
        pct_share = (receita / receita_total * 100.0) if receita_total > 0 else 0.0
        saida.append((categoria, receita, rank, pct_share))
    return saida


def executar(entrada: Path, saida: Path) -> None:
    """Lê ``top_categories.csv`` e grava ``dashboard_dataset.csv``."""
    if not entrada.is_file():
        raise FileNotFoundError(f"Arquivo de entrada inválido para viz: {entrada}")

    linhas_calculadas = construir_dataset_dashboard(entrada)
    linhas_formatadas = [
        (categoria, formatar_decimal(receita), rank, formatar_decimal(pct_share))
        for categoria, receita, rank, pct_share in linhas_calculadas
    ]
    escrever_csv(
        saida,
        cabecalho=["category", "revenue", "rank", "pct_share"],
        linhas=linhas_formatadas,
    )

