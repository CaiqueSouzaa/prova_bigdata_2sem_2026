#!/usr/bin/env bash
set -euo pipefail

# Executa o job ETL Medallion localmente sobre um volume reduzido (sem AWS).
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

VOLUME="${1:-2000}"
SAIDA_BASE="${2:-/tmp/mercadofacil_etl_local}"

echo "[local] Gerando dataset reduzido (volume=${VOLUME}) em ${SAIDA_BASE}/raw ..."
python3 "${REPO_ROOT}/gerar_dados.py" \
  --modo escala \
  --seed 42 \
  --volume "${VOLUME}" \
  --saida "${SAIDA_BASE}/raw"

echo "[local] Executando job PySpark (raw -> silver + quarentena -> gold) ..."
python3 "${REPO_ROOT}/aws-lab/job/etl_mercadofacil.py" \
  --raw-path "${SAIDA_BASE}/raw" \
  --silver-path "${SAIDA_BASE}/silver" \
  --quarentena-path "${SAIDA_BASE}/quarentena" \
  --gold-path "${SAIDA_BASE}/gold"

echo "[local] Tabelas geradas em ${SAIDA_BASE}/gold:"
ls -la "${SAIDA_BASE}/gold"

