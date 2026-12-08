#!/usr/bin/env bash
set -euo pipefail

# Resolve a raiz do repositorio independentemente do diretorio atual de execucao.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export PYTHONPATH="${SCRIPT_DIR}${PYTHONPATH:+:${PYTHONPATH}}"

exec python3 -m src.cli "$@"

