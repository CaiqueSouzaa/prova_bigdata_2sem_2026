#!/usr/bin/env bash
set -euo pipefail

# Orquestra o upload da camada raw, execucao do Glue Job 4.0 e do Glue Crawler.
# Uso: ./aws-lab/scripts/executar_pipeline_aws.sh <bucket_name> <glue_job_name> <crawler_name> [dir_dados_raw]

BUCKET_NAME="${1:?Informe o nome do bucket S3}"
GLUE_JOB_NAME="${2:?Informe o nome do Glue Job}"
CRAWLER_NAME="${3:?Informe o nome do Glue Crawler}"
RAW_DIR="${4:-aws-lab/data/escala}"
REGION="${AWS_REGION:-us-east-1}"

echo "[aws] Enviando camada raw (${RAW_DIR}) para s3://${BUCKET_NAME}/raw/ ..."
aws s3 sync "${RAW_DIR}" "s3://${BUCKET_NAME}/raw/" --region "${REGION}"

echo "[aws] Conferindo volume no S3:"
aws s3 ls "s3://${BUCKET_NAME}/raw/" --recursive --human-readable --summarize --region "${REGION}"

echo "[aws] Iniciando Glue Job '${GLUE_JOB_NAME}' ..."
RUN_ID="$(aws glue start-job-run --job-name "${GLUE_JOB_NAME}" --region "${REGION}" --query 'JobRunId' --output text)"
echo "[aws] JobRunId: ${RUN_ID}"

while true; do
  STATUS="$(aws glue get-job-run --job-name "${GLUE_JOB_NAME}" --run-id "${RUN_ID}" --region "${REGION}" --query 'JobRun.JobRunState' --output text)"
  echo "[aws] Status do Glue Job: ${STATUS}"
  if [[ "${STATUS}" == "SUCCEEDED" ]]; then
    break
  fi
  if [[ "${STATUS}" == "FAILED" || "${STATUS}" == "STOPPED" || "${STATUS}" == "TIMEOUT" || "${STATUS}" == "ERROR" ]]; then
    echo "[erro] Glue Job encerrou com status ${STATUS}." >&2
    exit 1
  fi
  sleep 15
done

echo "[aws] Iniciando Glue Crawler '${CRAWLER_NAME}' ..."
aws glue start-crawler --name "${CRAWLER_NAME}" --region "${REGION}"

while true; do
  CSTATE="$(aws glue get-crawler --name "${CRAWLER_NAME}" --region "${REGION}" --query 'Crawler.State' --output text)"
  echo "[aws] Status do Crawler: ${CSTATE}"
  if [[ "${CSTATE}" == "READY" ]]; then
    break
  fi
  sleep 10
done

echo "[aws] Pipeline na AWS concluído. Tabelas prontas para consulta no Amazon Athena."

