"""Interface de linha de comando (CLI) invocada pelo ``run.sh``.

Uso:
    ./run.sh <estagio> --input <caminho_entrada> --output <caminho_saida>
    ./run.sh api --input <diretorio_entrada> [--port <porta>]
"""
from __future__ import annotations

import argparse
import importlib
import sys
from pathlib import Path
from typing import Callable, Sequence

from src.stages import ESTAGIOS_VALIDOS


def _construir_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="run.sh",
        description="Interface de execução dos 11 estágios da plataforma MercadoFacil.",
    )
    parser.add_argument(
        "estagio",
        help=f"Nome do estágio ({', '.join(ESTAGIOS_VALIDOS)}).",
    )
    parser.add_argument(
        "--input",
        dest="input_path",
        required=True,
        help="Caminho do arquivo ou diretório de entrada.",
    )
    parser.add_argument(
        "--output",
        dest="output_path",
        default=None,
        help="Caminho do arquivo de saída (obrigatório exceto para o estágio api).",
    )
    parser.add_argument(
        "--port",
        dest="port",
        type=int,
        default=None,
        help="Porta HTTP do estágio api (padrão: 8000).",
    )
    return parser


def _carregar_executor(estagio: str) -> Callable[..., None]:
    """Importa dinamicamente a função ``executar`` do módulo do estágio."""
    nome_modulo = f"src.stages.{estagio}"
    try:
        modulo = importlib.import_module(nome_modulo)
    except ModuleNotFoundError as exc:
        if exc.name == nome_modulo:
            raise NotImplementedError(
                f"Estágio '{estagio}' ainda não foi implementado."
            ) from exc
        raise

    executor = getattr(modulo, "executar", None)
    if not callable(executor):
        raise RuntimeError(
            f"Módulo '{nome_modulo}' não define a função pública 'executar'."
        )
    return executor


def executar_cli(argv: Sequence[str] | None = None) -> int:
    """Valida argumentos, despacha o estágio solicitado e retorna o código de saída."""
    parser = _construir_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 2

    estagio = args.estagio
    if estagio not in ESTAGIOS_VALIDOS:
        print(
            f"[erro] Estágio desconhecido: '{estagio}'. "
            f"Valores aceitos: {', '.join(ESTAGIOS_VALIDOS)}.",
            file=sys.stderr,
        )
        return 2

    entrada = Path(args.input_path)
    if not entrada.exists():
        print(
            f"[erro] Caminho de entrada inexistente: '{entrada}'.",
            file=sys.stderr,
        )
        return 1

    if estagio == "api":
        if args.output_path is not None:
            print(
                "[erro] O estágio 'api' não aceita o argumento --output.",
                file=sys.stderr,
            )
            return 2
        if not entrada.is_dir():
            print(
                f"[erro] O estágio 'api' exige um diretório em --input: '{entrada}'.",
                file=sys.stderr,
            )
            return 1
        porta = 8000 if args.port is None else args.port
        if porta < 1 or porta > 65535:
            print(
                f"[erro] Porta inválida para o estágio 'api': {porta}. "
                "Use um inteiro entre 1 e 65535.",
                file=sys.stderr,
            )
            return 2
    else:
        if args.output_path is None:
            print(
                f"[erro] O estágio '{estagio}' exige o argumento --output.",
                file=sys.stderr,
            )
            return 2
        if args.port is not None:
            print(
                f"[erro] O estágio '{estagio}' não aceita o argumento --port.",
                file=sys.stderr,
            )
            return 2

    try:
        executor = _carregar_executor(estagio)
        if estagio == "api":
            executor(entrada=entrada, porta=porta)
        else:
            executor(entrada=entrada, saida=Path(args.output_path))
    except Exception as exc:  # noqa: BLE001 - falha controlada na borda da CLI
        print(f"[erro] Falha ao executar estágio '{estagio}': {exc}", file=sys.stderr)
        return 1

    return 0


def main() -> int:
    """Ponto de entrada padrão do módulo ``python -m src.cli``."""
    return executar_cli()


if __name__ == "__main__":
    raise SystemExit(main())

