"""Estágio ``dw`` — camada de Data Warehouse com ranking Top 5 categorias.

Carrega ``revenue_by_category.csv`` em um *data mart* dimensional em memória
(SQLite com ``dim_categoria`` e ``fato_receita_categoria``) e calcula as 5
categorias de maior receita via função analítica SQL ``ROW_NUMBER() OVER``
(desempate por ``category`` crescente).
"""
from __future__ import annotations

import csv
import sqlite3
from pathlib import Path
from typing import List, Tuple

from src.io_utils import escrever_csv, formatar_decimal

LIMITE_TOP_CATEGORIAS = 5


def calcular_top_categorias_dw(
    entrada: Path, limite: int = LIMITE_TOP_CATEGORIAS
) -> List[Tuple[str, float, int]]:
    """Carrega a receita por categoria em um mart relacional e calcula o ranking Top N."""
    registros: List[Tuple[str, float]] = []
    with entrada.open("r", encoding="utf-8", newline="") as fh:
        leitor = csv.DictReader(fh)
        for linha in leitor:
            categoria = str(linha["category"]).strip()
            receita = float(linha["revenue"])
            registros.append((categoria, receita))

    if not registros:
        return []

    conexao = sqlite3.connect(":memory:")
    try:
        cursor = conexao.cursor()
        cursor.executescript(
            """
            CREATE TABLE dim_categoria (
                sk_categoria INTEGER PRIMARY KEY AUTOINCREMENT,
                category TEXT NOT NULL UNIQUE
            );
            CREATE TABLE fato_receita_categoria (
                sk_categoria INTEGER NOT NULL,
                revenue REAL NOT NULL,
                FOREIGN KEY (sk_categoria) REFERENCES dim_categoria(sk_categoria)
            );
            """
        )

        for categoria, receita in registros:
            cursor.execute(
                "INSERT INTO dim_categoria (category) VALUES (?)", (categoria,)
            )
            sk_categoria = cursor.lastrowid
            cursor.execute(
                "INSERT INTO fato_receita_categoria (sk_categoria, revenue) VALUES (?, ?)",
                (sk_categoria, receita),
            )

        consulta_olap = """
            SELECT
                d.category AS category,
                f.revenue AS revenue,
                ROW_NUMBER() OVER (
                    ORDER BY f.revenue DESC, d.category ASC
                ) AS rank
            FROM fato_receita_categoria AS f
            INNER JOIN dim_categoria AS d
                ON f.sk_categoria = d.sk_categoria
            ORDER BY rank ASC
            LIMIT ?
        """
        linhas = cursor.execute(consulta_olap, (limite,)).fetchall()
        return [(str(cat), float(rev), int(rk)) for cat, rev, rk in linhas]
    finally:
        conexao.close()


def executar(entrada: Path, saida: Path) -> None:
    """Lê ``revenue_by_category.csv``, aplica ranking DW e grava ``top_categories.csv``."""
    if not entrada.is_file():
        raise FileNotFoundError(f"Arquivo de entrada inválido para dw: {entrada}")

    ranqueadas = calcular_top_categorias_dw(entrada)
    linhas = [
        (categoria, formatar_decimal(receita), rank)
        for categoria, receita, rank in ranqueadas
    ]
    escrever_csv(saida, cabecalho=["category", "revenue", "rank"], linhas=linhas)

