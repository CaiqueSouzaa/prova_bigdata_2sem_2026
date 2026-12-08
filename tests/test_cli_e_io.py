"""Testes unitários da CLI e dos utilitários de E/S."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from src.cli import executar_cli
from src.io_utils import (
    consolidar_part_para_arquivo,
    escrever_csv,
    escrever_json,
    formatar_decimal,
)


def test_formatar_decimal_duas_casas() -> None:
    assert formatar_decimal(10) == "10.00"
    assert formatar_decimal(12.3) == "12.30"
    assert formatar_decimal(12.345) == "12.35"


def test_escrever_csv_contrato_utf8_lf(tmp_path: Path) -> None:
    destino = tmp_path / "sub" / "saida.csv"
    escrever_csv(
        destino,
        cabecalho=["category", "revenue"],
        linhas=[("eletronicos", formatar_decimal(100.5)), ("moda", formatar_decimal(20))],
    )

    bruto = destino.read_bytes()
    assert b"\r\n" not in bruto
    texto = bruto.decode("utf-8")
    assert texto == "category,revenue\neletronicos,100.50\nmoda,20.00\n"


def test_escrever_json_chaves_ordenadas_utf8(tmp_path: Path) -> None:
    destino = tmp_path / "saida.json"
    escrever_json(destino, {"z": 1, "a": "café", "m": 2})

    bruto = destino.read_bytes()
    assert b"\r\n" not in bruto
    texto = bruto.decode("utf-8")
    assert '"café"' in texto
    chaves = list(json.loads(texto).keys())
    assert chaves == ["a", "m", "z"]


def test_consolidar_part_para_arquivo_mescla_partes_sem_duplicar_cabecalho(
    tmp_path: Path,
) -> None:
    spark_dir = tmp_path / "spark_out"
    spark_dir.mkdir()
    (spark_dir / "_SUCCESS").write_text("", encoding="utf-8")
    (spark_dir / "part-00000-abc.csv").write_bytes(b"word,count\nalpha,3\r\n")
    (spark_dir / "part-00001-def.csv").write_bytes(b"word,count\nbeta,2\r\n")

    destino = tmp_path / "final.csv"
    consolidar_part_para_arquivo(spark_dir, destino)

    assert not spark_dir.exists()
    assert destino.read_bytes() == b"word,count\nalpha,3\nbeta,2\n"


def test_cli_rejeita_estagio_desconhecido(tmp_path: Path) -> None:
    entrada = tmp_path / "in.txt"
    entrada.write_text("oi\n", encoding="utf-8")
    codigo = executar_cli(
        ["inexistente", "--input", str(entrada), "--output", str(tmp_path / "out.csv")]
    )
    assert codigo != 0


def test_cli_rejeita_entrada_inexistente(tmp_path: Path) -> None:
    codigo = executar_cli(
        [
            "wordcount",
            "--input",
            str(tmp_path / "nao_existe.txt"),
            "--output",
            str(tmp_path / "out.csv"),
        ]
    )
    assert codigo != 0


def test_cli_rejeita_falta_de_output_em_estagio_lote(tmp_path: Path) -> None:
    entrada = tmp_path / "in.txt"
    entrada.write_text("oi\n", encoding="utf-8")
    codigo = executar_cli(["wordcount", "--input", str(entrada)])
    assert codigo != 0


def test_cli_rejeita_porta_invalida_na_api(tmp_path: Path) -> None:
    codigo = executar_cli(["api", "--input", str(tmp_path), "--port", "70000"])
    assert codigo != 0


def test_cli_rejeita_output_na_api(tmp_path: Path) -> None:
    codigo = executar_cli(
        ["api", "--input", str(tmp_path), "--output", str(tmp_path / "nao.json")]
    )
    assert codigo != 0


def test_run_sh_usa_quebra_de_linha_lf() -> None:
    run_sh = Path("run.sh")
    assert run_sh.exists()
    assert b"\r\n" not in run_sh.read_bytes()
