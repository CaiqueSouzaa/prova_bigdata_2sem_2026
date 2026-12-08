"""Estágio ``stream`` — contagem acumulada de eventos em fluxo contínuo.

Utiliza **Apache Spark Structured Streaming** (``spark.readStream``) para consumir
os eventos de ``events.jsonl`` como fluxo em micro-batches sequenciais
(``maxFilesPerTrigger=1`` com ``trigger(availableNow=True)`` e ``outputMode="complete"``),
acumulando a contagem por ``event_type`` até consumir todo o fluxo.
"""
from __future__ import annotations

import tempfile
from pathlib import Path
from typing import Any, List, Tuple
from uuid import uuid4

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

from src.io_utils import criar_spark_session, escrever_csv

LINHAS_POR_MICROBATCH = 20

SCHEMA_EVENTOS = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("user_id", LongType(), True),
        StructField("product_id", LongType(), True),
        StructField("event_type", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("ts", LongType(), True),
    ]
)


def _preparar_microbatches(
    entrada: Path, diretorio_fluxo: Path, linhas_por_lote: int = LINHAS_POR_MICROBATCH
) -> int:
    """Divide a fonte JSONL em pequenos arquivos sequenciais para consumo em micro-batches."""
    arquivos_origem = (
        sorted(p for p in entrada.iterdir() if p.is_file() and p.suffix == ".jsonl")
        if entrada.is_dir()
        else [entrada]
    )

    total_linhas = 0
    lote_atual: List[str] = []
    indice_lote = 0

    for origem in arquivos_origem:
        with origem.open("r", encoding="utf-8") as fh:
            for linha in fh:
                conteudo = linha.strip()
                if not conteudo:
                    continue
                lote_atual.append(conteudo)
                total_linhas += 1
                if len(lote_atual) >= linhas_por_lote:
                    destino_lote = diretorio_fluxo / f"microbatch_{indice_lote:06d}.jsonl"
                    destino_lote.write_text(
                        "\n".join(lote_atual) + "\n", encoding="utf-8"
                    )
                    lote_atual = []
                    indice_lote += 1

    if lote_atual:
        destino_lote = diretorio_fluxo / f"microbatch_{indice_lote:06d}.jsonl"
        destino_lote.write_text("\n".join(lote_atual) + "\n", encoding="utf-8")

    return total_linhas


def contar_eventos_em_fluxo(
    entrada: Path,
    spark: Any | None = None,
    linhas_por_lote: int = LINHAS_POR_MICROBATCH,
) -> List[Tuple[str, int]]:
    """Consome ``events.jsonl`` via Spark Structured Streaming e retorna ``(event_type, count)``."""
    gerenciar_spark = spark is None
    with tempfile.TemporaryDirectory(prefix="mercadofacil_stream_") as tmp:
        tmp_path = Path(tmp)
        dir_fluxo = tmp_path / "fluxo"
        dir_checkpoint = tmp_path / "checkpoint"
        dir_fluxo.mkdir(parents=True, exist_ok=True)

        total_linhas = _preparar_microbatches(
            entrada, dir_fluxo, linhas_por_lote=linhas_por_lote
        )
        if total_linhas == 0:
            return []

        sessao = spark if spark is not None else criar_spark_session("mercadofacil-stream")
        nome_tabela = f"contagem_eventos_{uuid4().hex[:8]}"
        try:
            df_stream = (
                sessao.readStream.schema(SCHEMA_EVENTOS)
                .option("maxFilesPerTrigger", 1)
                .json(str(dir_fluxo))
            )

            agregado = (
                df_stream.filter(F.col("event_type").isNotNull())
                .groupBy("event_type")
                .count()
            )

            consulta = (
                agregado.writeStream.outputMode("complete")
                .format("memory")
                .queryName(nome_tabela)
                .option("checkpointLocation", str(dir_checkpoint))
                .trigger(availableNow=True)
                .start()
            )
            consulta.awaitTermination()

            linhas_df = sessao.sql(
                f"SELECT event_type, count FROM {nome_tabela} ORDER BY event_type ASC"
            ).collect()
            return [(str(row["event_type"]), int(row["count"])) for row in linhas_df]
        finally:
            try:
                sessao.catalog.dropTempView(nome_tabela)
            except Exception:  # noqa: BLE001
                pass
            if gerenciar_spark:
                sessao.stop()


def executar(entrada: Path, saida: Path, spark: Any | None = None) -> None:
    """Consome ``events.jsonl`` em fluxo e grava ``event_counts.csv``."""
    if not entrada.exists():
        raise FileNotFoundError(f"Entrada inexistente para stream: {entrada}")

    contagens = contar_eventos_em_fluxo(entrada, spark=spark)
    escrever_csv(saida, cabecalho=["event_type", "count"], linhas=contagens)

