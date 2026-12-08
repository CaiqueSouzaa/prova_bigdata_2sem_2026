"""Utilitários de entrada/saída, formatação e sessão Spark offline.

Centraliza os contratos obrigatórios de escrita definidos no enunciado:
- CSV em UTF-8, separador ',', cabeçalho explícito, quebra de linha '\\n', sem índice;
- Valores monetários e percentuais com exatamente 2 casas decimais;
- JSON em UTF-8 com chaves ordenadas;
- Conversão de saídas ``part-*`` do Spark para o arquivo único indicado em ``--output``.
"""
from __future__ import annotations

import csv
import json
import shutil
from pathlib import Path
from typing import Any, Iterable, Sequence


def formatar_decimal(valor: float | int) -> str:
    """Formata um número monetário ou percentual com exatamente 2 casas decimais."""
    return f"{float(valor):.2f}"


def garantir_diretorio_pai(caminho: Path) -> None:
    """Garante que o diretório pai do caminho de destino exista."""
    caminho.parent.mkdir(parents=True, exist_ok=True)


def escrever_csv(
    caminho: Path,
    cabecalho: Sequence[str],
    linhas: Iterable[Sequence[Any]],
) -> None:
    """Grava arquivo CSV em UTF-8, separador ',', quebra de linha '\\n' e sem índice."""
    garantir_diretorio_pai(caminho)
    with caminho.open("w", encoding="utf-8", newline="") as arquivo:
        escritor = csv.writer(arquivo, delimiter=",", lineterminator="\n")
        escritor.writerow(cabecalho)
        for linha in linhas:
            escritor.writerow(linha)


def escrever_json(caminho: Path, dados: Any) -> None:
    """Grava arquivo JSON em UTF-8 com chaves ordenadas e quebra de linha final."""
    garantir_diretorio_pai(caminho)
    conteudo = json.dumps(dados, ensure_ascii=False, sort_keys=True, indent=2)
    with caminho.open("w", encoding="utf-8", newline="\n") as arquivo:
        arquivo.write(conteudo)
        arquivo.write("\n")


def consolidar_part_para_arquivo(
    diretorio_spark: Path,
    destino: Path,
    extensao: str = ".csv",
    remover_origem: bool = True,
) -> None:
    """Consolida arquivos ``part-*`` emitidos pelo Spark em um único arquivo de saída.

    Preserva o cabeçalho apenas do primeiro arquivo ``part-*`` quando houver mais de um,
    normalizando quebras de linha para ``\\n`` em UTF-8.
    """
    partes = sorted(
        p for p in diretorio_spark.iterdir()
        if p.is_file() and p.name.startswith("part-") and p.name.endswith(extensao)
    )
    if not partes:
        raise FileNotFoundError(
            f"Nenhum arquivo part-*{extensao} encontrado em {diretorio_spark}"
        )

    garantir_diretorio_pai(destino)
    cabecalho_escrito = False
    with destino.open("w", encoding="utf-8", newline="\n") as saida:
        for parte in partes:
            with parte.open("r", encoding="utf-8") as entrada:
                linhas = entrada.read().splitlines()
            if not linhas:
                continue
            inicio = 0
            if cabecalho_escrito:
                inicio = 1
            else:
                cabecalho_escrito = True
            for linha in linhas[inicio:]:
                saida.write(linha)
                saida.write("\n")

    if remover_origem and diretorio_spark.exists():
        shutil.rmtree(diretorio_spark)


def criar_spark_session(app_name: str) -> Any:
    """Cria uma ``SparkSession`` local otimizada para execução offline em container."""
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark

