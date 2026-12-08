"""Estágio ``nosql`` — catálogo de produtos no modelo orientado a documentos.

Modela o catálogo da MercadoFacil como uma coleção NoSQL orientada a documentos
JSON (``ColecaoDocumentosNoSQL``), com índice secundário por categoria e
pipeline de agregação (``$match``, ``$group``, ``$sort``) equivalente ao padrão
de bancos documentais como o MongoDB.

Inclui *parser* (``parse_catalogo``) e *printer* (``print_catalogo``) que garantem
a propriedade *round-trip*:
    ``parse_catalogo(print_catalogo(parse_catalogo(x))) == parse_catalogo(x)``
normalizando ``product_id`` para ``int``, ``price`` para ``float`` e preservando a
ordem de campos ``product_id, category, brand, price, title``.
"""
from __future__ import annotations

import json
import math
from collections import defaultdict
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Sequence, Tuple

from src.io_utils import escrever_json

CAMPOS_PRODUTO: Tuple[str, ...] = (
    "product_id",
    "category",
    "brand",
    "price",
    "title",
)


def _normalizar_documento_produto(bruto: Mapping[str, Any]) -> Dict[str, Any]:
    """Normaliza tipos e ordem canônica de campos de um documento de produto."""
    if not isinstance(bruto, Mapping):
        raise ValueError("Cada produto do catálogo deve ser um objeto JSON.")

    faltantes = [c for c in CAMPOS_PRODUTO if c not in bruto]
    if faltantes:
        raise ValueError(f"Documento de produto sem campos obrigatórios: {faltantes}")

    raw_id = bruto["product_id"]
    if isinstance(raw_id, bool):
        raise ValueError("product_id não pode ser booleano.")
    product_id = int(raw_id)

    raw_price = bruto["price"]
    if isinstance(raw_price, bool):
        raise ValueError("price não pode ser booleano.")
    price = float(raw_price)
    if not math.isfinite(price):
        raise ValueError(f"price inválido (não finito): {raw_price}")

    # Ordem fixa obrigatória dos cinco campos principais.
    documento: Dict[str, Any] = {
        "product_id": product_id,
        "category": str(bruto["category"]),
        "brand": str(bruto["brand"]),
        "price": price,
        "title": str(bruto["title"]),
    }

    # Flexibilidade de esquema (modelo documental): preserva eventuais campos extras
    # em ordem determinística após os cinco campos canônicos.
    for chave_extra in sorted(k for k in bruto.keys() if k not in CAMPOS_PRODUTO):
        documento[str(chave_extra)] = bruto[chave_extra]

    return documento


def parse_catalogo(texto: str) -> List[Dict[str, Any]]:
    """Faz o *parse* do catálogo JSON normalizando tipos e ordem dos campos."""
    dados = json.loads(texto)
    if not isinstance(dados, list):
        raise ValueError("O catálogo de produtos deve ser um array JSON.")
    return [_normalizar_documento_produto(item) for item in dados]


def print_catalogo(documentos: Sequence[Mapping[str, Any]]) -> str:
    """Serializa o catálogo normalizado em JSON UTF-8 mantendo a ordem dos campos."""
    normalizados = [_normalizar_documento_produto(doc) for doc in documentos]
    return json.dumps(normalizados, ensure_ascii=False, indent=2, sort_keys=False) + "\n"


class ColecaoDocumentosNoSQL:
    """Coleção NoSQL orientada a documentos com índices secundários e agregação."""

    def __init__(self, nome: str) -> None:
        self.nome = nome
        self._documentos: List[Dict[str, Any]] = []
        self._indices: Dict[str, Dict[Any, List[int]]] = {}

    def inserir_muitos(self, documentos: Iterable[Mapping[str, Any]]) -> int:
        """Insere documentos normalizados na coleção e atualiza índices ativos."""
        inseridos = 0
        for doc in documentos:
            copia = dict(doc)
            pos = len(self._documentos)
            self._documentos.append(copia)
            for campo, mapa in self._indices.items():
                if campo in copia:
                    mapa[copia[campo]].append(pos)
            inseridos += 1
        return inseridos

    def criar_indice(self, campo: str) -> None:
        """Cria um índice secundário invertido para consultas rápidas por ``campo``."""
        mapa: Dict[Any, List[int]] = defaultdict(list)
        for pos, doc in enumerate(self._documentos):
            if campo in doc:
                mapa[doc[campo]].append(pos)
        self._indices[campo] = mapa

    def buscar(self, filtro: Mapping[str, Any] | None = None) -> List[Dict[str, Any]]:
        """Consulta documentos aplicando filtro de igualdade (usando índice quando existir)."""
        if not filtro:
            return [dict(doc) for doc in self._documentos]

        candidatos: Sequence[Dict[str, Any]] = self._documentos
        for campo, valor in filtro.items():
            if campo in self._indices:
                posicoes = self._indices[campo].get(valor, [])
                candidatos = [self._documentos[p] for p in posicoes]
                break

        return [
            dict(doc)
            for doc in candidatos
            if all(doc.get(k) == v for k, v in filtro.items())
        ]

    def agregar(self, pipeline: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
        """Executa pipeline de agregação documental (``$match``, ``$group``, ``$sort``)."""
        fluxo: List[Dict[str, Any]] = [dict(doc) for doc in self._documentos]

        for estagio in pipeline:
            if "$match" in estagio:
                criterios = estagio["$match"]
                fluxo = [
                    doc
                    for doc in fluxo
                    if all(doc.get(k) == v for k, v in criterios.items())
                ]
            elif "$group" in estagio:
                spec = estagio["$group"]
                expr_id = spec["_id"]
                campo_grupo = (
                    expr_id[1:]
                    if isinstance(expr_id, str) and expr_id.startswith("$")
                    else None
                )
                grupos: Dict[Any, List[Dict[str, Any]]] = defaultdict(list)
                for doc in fluxo:
                    chave = doc.get(campo_grupo) if campo_grupo is not None else expr_id
                    grupos[chave].append(doc)

                saida_grupo: List[Dict[str, Any]] = []
                for chave, itens in grupos.items():
                    reg: Dict[str, Any] = {"_id": chave}
                    for nome_campo, operacao in spec.items():
                        if nome_campo == "_id":
                            continue
                        if isinstance(operacao, Mapping) and "$sum" in operacao:
                            expr_soma = operacao["$sum"]
                            if expr_soma == 1:
                                reg[nome_campo] = len(itens)
                            elif isinstance(expr_soma, str) and expr_soma.startswith("$"):
                                attr = expr_soma[1:]
                                reg[nome_campo] = sum(float(i.get(attr, 0)) for i in itens)
                            else:
                                raise ValueError(f"Expressão $sum não suportada: {expr_soma}")
                        else:
                            raise ValueError(f"Operador $group não suportado: {operacao}")
                    saida_grupo.append(reg)
                fluxo = saida_grupo
            elif "$sort" in estagio:
                criterios_ordem = list(estagio["$sort"].items())
                for campo, direcao in reversed(criterios_ordem):
                    fluxo.sort(key=lambda d: d[campo], reverse=(direcao < 0))
            else:
                raise ValueError(f"Estágio de agregação não suportado: {list(estagio.keys())}")

        return fluxo


def contar_produtos_por_categoria(texto_json: str) -> Dict[str, int]:
    """Carrega o catálogo em uma coleção NoSQL documental e agrega por categoria."""
    documentos = parse_catalogo(texto_json)
    colecao = ColecaoDocumentosNoSQL(nome="catalogo_produtos")
    colecao.criar_indice("category")
    colecao.inserir_muitos(documentos)

    agregados = colecao.agregar(
        [
            {"$group": {"_id": "$category", "total": {"$sum": 1}}},
            {"$sort": {"_id": 1}},
        ]
    )
    return {str(item["_id"]): int(item["total"]) for item in agregados}


def executar(entrada: Path, saida: Path) -> None:
    """Lê ``products.json``, agrega via coleção NoSQL e grava ``catalog_query.json``."""
    if not entrada.is_file():
        raise FileNotFoundError(f"Arquivo de entrada inválido para nosql: {entrada}")

    texto = entrada.read_text(encoding="utf-8")
    resultado = contar_produtos_por_categoria(texto)
    escrever_json(saida, resultado)

