"""Estágio ``ml`` — classificação de conversão de eventos com ``scikit-learn``.

Segue exatamente a configuração determinística especificada no enunciado:
- Features (ordem fixa, sem ``event_type_idx`` para evitar *data leakage*):
  ``["price", "price_ratio", "user_bucket"]``;
- Rótulo: ``"converteu"``;
- Divisão: ``train_test_split(X, y, test_size=0.3, random_state=42, shuffle=True)``;
- Modelo: ``DecisionTreeClassifier(random_state=42)``;
- Métrica: acurácia no conjunto de teste arredondada com ``round(x, 4)``.
"""
from __future__ import annotations

from pathlib import Path
from typing import Dict, Tuple

from src.io_utils import escrever_json

FEATURES_ORDENADAS: Tuple[str, ...] = ("price", "price_ratio", "user_bucket")
COLUNA_ROTULO = "converteu"


def treinar_e_avaliar_conversao(entrada: Path) -> Dict[str, float]:
    """Lê ``features.parquet``, treina ``DecisionTreeClassifier`` e retorna ``{"accuracy": ...}``."""
    import pandas as pd
    from sklearn.metrics import accuracy_score
    from sklearn.model_selection import train_test_split
    from sklearn.tree import DecisionTreeClassifier

    df = pd.read_parquet(entrada)

    colunas_necessarias = list(FEATURES_ORDENADAS) + [COLUNA_ROTULO]
    faltantes = [c for c in colunas_necessarias if c not in df.columns]
    if faltantes:
        raise ValueError(
            f"Colunas obrigatórias ausentes em {entrada}: {faltantes}"
        )

    x_dados = df[list(FEATURES_ORDENADAS)]
    y_rotulo = df[COLUNA_ROTULO]

    x_treino, x_teste, y_treino, y_teste = train_test_split(
        x_dados,
        y_rotulo,
        test_size=0.3,
        random_state=42,
        shuffle=True,
    )

    modelo = DecisionTreeClassifier(random_state=42)
    modelo.fit(x_treino, y_treino)
    predicoes = modelo.predict(x_teste)

    acuracia = float(accuracy_score(y_teste, predicoes))
    return {"accuracy": round(acuracia, 4)}


def executar(entrada: Path, saida: Path) -> None:
    """Executa treino/avaliação sobre ``features.parquet`` e grava ``ml_metrics.json``."""
    if not entrada.is_file():
        raise FileNotFoundError(f"Arquivo de entrada inválido para ml: {entrada}")

    metricas = treinar_e_avaliar_conversao(entrada)
    escrever_json(saida, metricas)
