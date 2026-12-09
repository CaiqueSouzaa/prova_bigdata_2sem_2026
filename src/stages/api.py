"""Estágio ``api`` — serviço HTTP local concorrente (somente leitura).

Carrega na inicialização os artefatos pré-calculados do pipeline
(``revenue_by_category.csv``, ``top_categories.csv``, ``dashboard_dataset.csv``
e ``pipeline_summary.json``) e sobe um servidor HTTP real baseado em
``http.server.ThreadingHTTPServer`` escutando em ``0.0.0.0:<porta>``.

Endpoints:
- ``GET /health``
- ``GET /receita-por-categoria``
- ``GET /receita-por-categoria/{categoria}``
- ``GET /top-categorias``
- ``GET /resumo``
"""
from __future__ import annotations

import csv
import json
import signal
import threading
from dataclasses import dataclass
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List, Type
from urllib.parse import unquote, urlsplit

from src.io_utils import formatar_decimal

ARQUIVOS_OBRIGATORIOS = (
    "revenue_by_category.csv",
    "top_categories.csv",
    "dashboard_dataset.csv",
    "pipeline_summary.json",
)


@dataclass(frozen=True)
class RepositorioSomenteLeitura:
    """Mantém em memória os dados carregados na inicialização (imutável em leitura)."""

    receitas_ordenadas: List[Dict[str, str]]
    receita_por_categoria: Dict[str, Dict[str, str]]
    top_categorias: List[Dict[str, Any]]
    resumo: Dict[str, Any]


def carregar_repositorio(diretorio: Path) -> RepositorioSomenteLeitura:
    """Lê e valida os quatro arquivos de saída exigidos pela API."""
    faltantes = [
        nome for nome in ARQUIVOS_OBRIGATORIOS if not (diretorio / nome).is_file()
    ]
    if faltantes:
        raise FileNotFoundError(
            f"Arquivos obrigatórios ausentes para a API em {diretorio}: {faltantes}"
        )

    receitas_lista: List[Dict[str, str]] = []
    with (diretorio / "revenue_by_category.csv").open(
        "r", encoding="utf-8", newline=""
    ) as fh:
        for linha in csv.DictReader(fh):
            item = {
                "category": str(linha["category"]),
                "revenue": formatar_decimal(float(linha["revenue"])),
            }
            receitas_lista.append(item)
    receitas_lista.sort(key=lambda d: d["category"])
    mapa_receita = {item["category"]: item for item in receitas_lista}

    # Valida também top_categories.csv na inicialização (somente leitura).
    with (diretorio / "top_categories.csv").open(
        "r", encoding="utf-8", newline=""
    ) as fh:
        _ = list(csv.DictReader(fh))

    top_categorias: List[Dict[str, Any]] = []
    with (diretorio / "dashboard_dataset.csv").open(
        "r", encoding="utf-8", newline=""
    ) as fh:
        for linha in csv.DictReader(fh):
            top_categorias.append(
                {
                    "category": str(linha["category"]),
                    "pct_share": formatar_decimal(float(linha["pct_share"])),
                    "rank": int(linha["rank"]),
                    "revenue": formatar_decimal(float(linha["revenue"])),
                }
            )
    top_categorias.sort(key=lambda d: d["rank"])

    resumo = json.loads(
        (diretorio / "pipeline_summary.json").read_text(encoding="utf-8")
    )

    return RepositorioSomenteLeitura(
        receitas_ordenadas=receitas_lista,
        receita_por_categoria=mapa_receita,
        top_categorias=top_categorias,
        resumo=resumo,
    )


def _eh_rota_conhecida(caminho: str) -> bool:
    """Indica se o caminho corresponde a uma rota suportada pela API."""
    if caminho in ("/health", "/receita-por-categoria", "/top-categorias", "/resumo"):
        return True
    prefixo = "/receita-por-categoria/"
    if caminho.startswith(prefixo):
        resto = caminho[len(prefixo) :]
        return bool(resto) and "/" not in resto
    return False


def criar_handler(
    repositorio: RepositorioSomenteLeitura,
) -> Type[BaseHTTPRequestHandler]:
    """Cria a classe de *handler* HTTP vinculada ao repositório em memória."""

    class MercadoFacilHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def _enviar_json(
            self,
            status: int,
            payload: Any,
            cabecalhos_extras: Dict[str, str] | None = None,
        ) -> None:
            corpo = json.dumps(
                payload, ensure_ascii=False, sort_keys=True
            ).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(corpo)))
            if cabecalhos_extras:
                for chave, valor in cabecalhos_extras.items():
                    self.send_header(chave, valor)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(corpo)

        def _tratar_metodo_nao_permitido(self) -> None:
            caminho = urlsplit(self.path).path
            if _eh_rota_conhecida(caminho):
                self._enviar_json(
                    HTTPStatus.METHOD_NOT_ALLOWED,
                    {"erro": f"Método {self.command} não permitido para {caminho}."},
                    cabecalhos_extras={"Allow": "GET"},
                )
            else:
                self._enviar_json(
                    HTTPStatus.NOT_FOUND,
                    {"erro": f"Caminho não encontrado: {caminho}."},
                )

        def do_GET(self) -> None:  # noqa: N802 - convenção BaseHTTPRequestHandler
            caminho = urlsplit(self.path).path

            if caminho == "/health":
                self._enviar_json(HTTPStatus.OK, {"status": "ok"})
                return

            if caminho == "/receita-por-categoria":
                self._enviar_json(HTTPStatus.OK, repositorio.receitas_ordenadas)
                return

            if caminho == "/top-categorias":
                self._enviar_json(HTTPStatus.OK, repositorio.top_categorias)
                return

            if caminho == "/resumo":
                self._enviar_json(HTTPStatus.OK, repositorio.resumo)
                return

            prefixo = "/receita-por-categoria/"
            if caminho.startswith(prefixo):
                bruto_cat = caminho[len(prefixo) :]
                if bruto_cat and "/" not in bruto_cat:
                    categoria = unquote(bruto_cat)
                    item = repositorio.receita_por_categoria.get(categoria)
                    if item is not None:
                        self._enviar_json(HTTPStatus.OK, item)
                    else:
                        self._enviar_json(
                            HTTPStatus.NOT_FOUND,
                            {"erro": f"Categoria não encontrada: '{categoria}'."},
                        )
                    return

            self._enviar_json(
                HTTPStatus.NOT_FOUND,
                {"erro": f"Caminho não encontrado: {caminho}."},
            )

        def do_POST(self) -> None:  # noqa: N802
            self._tratar_metodo_nao_permitido()

        def do_PUT(self) -> None:  # noqa: N802
            self._tratar_metodo_nao_permitido()

        def do_DELETE(self) -> None:  # noqa: N802
            self._tratar_metodo_nao_permitido()

        def do_PATCH(self) -> None:  # noqa: N802
            self._tratar_metodo_nao_permitido()

        def do_OPTIONS(self) -> None:  # noqa: N802
            self._tratar_metodo_nao_permitido()

        def do_HEAD(self) -> None:  # noqa: N802
            self._tratar_metodo_nao_permitido()

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            """Mantém logs concisos no stderr sem poluir a saída."""
            return

    return MercadoFacilHandler


class ServidorMercadoFacil(ThreadingHTTPServer):
    """Servidor HTTP multi-thread para atendimento concorrente de clientes."""

    allow_reuse_address = True
    daemon_threads = True


def criar_servidor(
    diretorio: Path, host: str = "0.0.0.0", porta: int = 8000
) -> ServidorMercadoFacil:
    """Instancia o servidor HTTP já carregado com os artefatos de ``diretorio``."""
    repositorio = carregar_repositorio(diretorio)
    handler = criar_handler(repositorio)
    return ServidorMercadoFacil((host, porta), handler)


def executar(entrada: Path, porta: int = 8000) -> None:
    """Sobe o serviço HTTP em primeiro plano até receber sinal de encerramento."""
    if not entrada.is_dir():
        raise NotADirectoryError(
            f"O estágio 'api' exige um diretório em --input: {entrada}"
        )

    servidor = criar_servidor(entrada, host="0.0.0.0", porta=porta)

    def _encerrar(_signum: int, _frame: Any) -> None:
        threading.Thread(target=servidor.shutdown, daemon=True).start()

    if threading.current_thread() is threading.main_thread():
        signal.signal(signal.SIGTERM, _encerrar)
        signal.signal(signal.SIGINT, _encerrar)

    try:
        servidor.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        servidor.server_close()
