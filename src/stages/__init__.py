"""Registro dos estágios executáveis da plataforma MercadoFacil."""
from __future__ import annotations

from typing import Tuple

ESTAGIOS_LOTE: Tuple[str, ...] = (
    "wordcount",
    "stream",
    "nosql",
    "rdd",
    "sql",
    "ml",
    "nlp",
    "dw",
    "viz",
    "pipeline",
)

ESTAGIOS_VALIDOS: Tuple[str, ...] = ESTAGIOS_LOTE + ("api",)

