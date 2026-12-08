"""Estágio ``wordcount`` — contagem de palavras seguindo o paradigma MapReduce.

Etapas explícitas do modelo distribuído (Hadoop MapReduce):
1. ``dividir_em_particoes`` (Input Splits): particiona as linhas de entrada em blocos;
2. ``fase_map`` (Map): tokeniza cada linha por espaço em branco (``str.split()``),
   preservando maiúsculas/minúsculas, e emite pares ``(palavra, 1)``;
3. ``fase_combiner`` (Combiner): reduz localmente os pares de cada partição antes
   do tráfego de embaralhamento;
4. ``fase_shuffle_e_sort`` (Shuffle & Sort): agrupa todas as contagens parciais por
   chave (palavra) entre partições;
5. ``fase_reduce`` (Reduce): soma as contagens parciais de cada chave e emite o
   resultado consolidado ordenado por ``count`` decrescente e ``word`` crescente.
"""
from __future__ import annotations

from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Dict, Iterable, List, Sequence, Tuple

from src.io_utils import escrever_csv

NUM_PARTICOES_PADRAO = 4


def dividir_em_particoes(
    linhas: Sequence[str], num_particoes: int = NUM_PARTICOES_PADRAO
) -> List[List[str]]:
    """Divide a entrada em partições equilibradas (equivalente aos *Input Splits*)."""
    if not linhas:
        return []
    qtd = max(1, min(num_particoes, len(linhas)))
    particoes: List[List[str]] = [[] for _ in range(qtd)]
    for indice, linha in enumerate(linhas):
        particoes[indice % qtd].append(linha)
    return particoes


def fase_map(particao: Iterable[str]) -> List[Tuple[str, int]]:
    """Fase Map: emite ``(token, 1)`` para cada token separado por espaço em branco."""
    pares: List[Tuple[str, int]] = []
    for linha in particao:
        for token in linha.split():
            pares.append((token, 1))
    return pares


def fase_combiner(pares: Iterable[Tuple[str, int]]) -> List[Tuple[str, int]]:
    """Fase Combiner: agrega contagens parciais localmente em cada partição."""
    acumulador: Dict[str, int] = defaultdict(int)
    for palavra, contagem in pares:
        acumulador[palavra] += contagem
    return list(acumulador.items())


def _executar_map_e_combiner(particao: Sequence[str]) -> List[Tuple[str, int]]:
    """Executa Map seguido de Combiner em uma partição individual."""
    return fase_combiner(fase_map(particao))


def fase_shuffle_e_sort(
    resultados_particoes: Iterable[Iterable[Tuple[str, int]]],
) -> Dict[str, List[int]]:
    """Fase Shuffle & Sort: agrupa valores intermediários por chave ordenada."""
    agrupado: Dict[str, List[int]] = defaultdict(list)
    for lista_pares in resultados_particoes:
        for chave, valor in lista_pares:
            agrupado[chave].append(valor)
    return {chave: agrupado[chave] for chave in sorted(agrupado.keys())}


def fase_reduce(chave: str, valores: Iterable[int]) -> Tuple[str, int]:
    """Fase Reduce: soma todas as contagens parciais associadas à mesma chave."""
    return (chave, sum(valores))


def executar_mapreduce(
    linhas: Sequence[str], num_particoes: int = NUM_PARTICOES_PADRAO
) -> List[Tuple[str, int]]:
    """Executa o fluxo completo Map → Combiner → Shuffle/Sort → Reduce."""
    particoes = dividir_em_particoes(linhas, num_particoes=num_particoes)
    if not particoes:
        return []

    # Execução paralela das tarefas Map (+ Combiner) por partição.
    with ThreadPoolExecutor(max_workers=len(particoes)) as executor:
        resultados_map = list(executor.map(_executar_map_e_combiner, particoes))

    grupos = fase_shuffle_e_sort(resultados_map)

    # Execução paralela das tarefas Reduce sobre cada chave agrupada.
    with ThreadPoolExecutor(max_workers=len(particoes)) as executor:
        reduzidos = list(
            executor.map(lambda item: fase_reduce(item[0], item[1]), grupos.items())
        )

    # Ordenação exigida: count decrescente e, em empate, word crescente.
    reduzidos.sort(key=lambda item: (-item[1], item[0]))
    return reduzidos


def executar(entrada: Path, saida: Path) -> None:
    """Lê ``titles.txt``, conta tokens via MapReduce e grava ``wordcount.csv``."""
    if not entrada.is_file():
        raise FileNotFoundError(f"Arquivo de entrada inválido para wordcount: {entrada}")

    linhas = entrada.read_text(encoding="utf-8").splitlines()
    resultados = executar_mapreduce(linhas)
    escrever_csv(saida, cabecalho=["word", "count"], linhas=resultados)

