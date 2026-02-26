#!/usr/bin/env bash
set -euo pipefail

# Dataproc DAG 변수 bootstrap (dev)
# 사용:
#   DATAPROC_TRANSFORM_MAIN_PY=gs://.../transform.py \
#   DATAPROC_DQ_MAIN_PY=gs://.../dq.py \
#   bash airflow/scripts/bootstrap_dataproc_dev.sh

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
AIRFLOW_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
ROOT_DIR="$(cd "${AIRFLOW_DIR}/.." && pwd)"
ENV_FILE_PATH="${ROOT_DIR}/.env.dev"

if [[ ! -f "${ENV_FILE_PATH}" ]]; then
  echo "[ERROR] env file not found: ${ENV_FILE_PATH}"
  exit 1
fi

set -a
# shellcheck disable=SC1090
source "${ENV_FILE_PATH}"
set +a

CONN_ID="${GCP_CONN_ID:?GCP_CONN_ID is required in .env.dev}"
BUCKET="${GCS_BUCKET:?GCS_BUCKET is required in .env.dev}"
PROJECT_ID="${GCP_PROJECT_ID:?GCP_PROJECT_ID is required in .env.dev}"
REGION="${DATAPROC_REGION:-${GCP_REGION:-}}"
if [[ -z "${REGION}" ]]; then
  echo "[ERROR] DATAPROC_REGION or GCP_REGION is required in .env.dev"
  exit 1
fi

TRANSFORM_MAIN_PY="${DATAPROC_TRANSFORM_MAIN_PY:-}"
DQ_MAIN_PY="${DATAPROC_DQ_MAIN_PY:-}"
if [[ -z "${TRANSFORM_MAIN_PY}" || -z "${DQ_MAIN_PY}" ]]; then
  echo "[ERROR] DATAPROC_TRANSFORM_MAIN_PY and DATAPROC_DQ_MAIN_PY are required."
  echo "        Example:"
  echo "        DATAPROC_TRANSFORM_MAIN_PY=gs://<bucket>/jobs/transform.py DATAPROC_DQ_MAIN_PY=gs://<bucket>/jobs/dq.py bash airflow/scripts/bootstrap_dataproc_dev.sh"
  exit 1
fi

DATASET_NAME="${DATASET_NAME:-orders}"
GCS_RAW_PREFIX="${GCS_RAW_PREFIX:-raw}"
GCS_TEMP_PREFIX="${GCS_TEMP_PREFIX:-temp}"
GCS_PROCESSED_PREFIX="${GCS_PROCESSED_PREFIX:-processed}"
GCS_REJECTED_PREFIX="${GCS_REJECTED_PREFIX:-rejected}"
GCS_MONITORING_PREFIX="${GCS_MONITORING_PREFIX:-monitoring/ge}"
IDEMPOTENCY_MODE="${IDEMPOTENCY_MODE:-fail}"
ORDER_STATUS_ALLOWED="${ORDER_STATUS_ALLOWED:-created,approved,invoiced,processing,shipped,delivered,canceled,unavailable}"
DATAPROC_SUBNET_URI="${DATAPROC_SUBNET_URI:-}"
DATAPROC_SERVICE_ACCOUNT="${DATAPROC_SERVICE_ACCOUNT:-}"
DATAPROC_STAGING_BUCKET="${DATAPROC_STAGING_BUCKET:-}"

COMPOSE_CMD=(
  docker compose
  -f "${ROOT_DIR}/docker-compose.yaml"
  -f "${ROOT_DIR}/docker-compose.dev.yaml"
  --env-file "${ENV_FILE_PATH}"
)

"${COMPOSE_CMD[@]}" up -d airflow-apiserver

"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow variables set GCP_CONN_ID "${CONN_ID}"
"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow variables set GCS_BUCKET "${BUCKET}"
"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow variables set DATASET_NAME "${DATASET_NAME}"
"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow variables set GCS_RAW_PREFIX "${GCS_RAW_PREFIX}"
"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow variables set GCS_TEMP_PREFIX "${GCS_TEMP_PREFIX}"
"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow variables set GCS_PROCESSED_PREFIX "${GCS_PROCESSED_PREFIX}"
"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow variables set GCS_REJECTED_PREFIX "${GCS_REJECTED_PREFIX}"
"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow variables set GCS_MONITORING_PREFIX "${GCS_MONITORING_PREFIX}"
"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow variables set IDEMPOTENCY_MODE "${IDEMPOTENCY_MODE}"
"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow variables set ORDER_STATUS_ALLOWED "${ORDER_STATUS_ALLOWED}"

"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow variables set DATAPROC_PROJECT_ID "${PROJECT_ID}"
"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow variables set DATAPROC_REGION "${REGION}"
"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow variables set DATAPROC_TRANSFORM_MAIN_PY "${TRANSFORM_MAIN_PY}"
"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow variables set DATAPROC_DQ_MAIN_PY "${DQ_MAIN_PY}"
"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow variables set DATAPROC_SUBNET_URI "${DATAPROC_SUBNET_URI}"
"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow variables set DATAPROC_SERVICE_ACCOUNT "${DATAPROC_SERVICE_ACCOUNT}"
"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow variables set DATAPROC_STAGING_BUCKET "${DATAPROC_STAGING_BUCKET}"

echo
echo "[INFO] Dataproc variables configured for dev."
"${COMPOSE_CMD[@]}" exec airflow-apiserver bash -lc '
for k in \
  GCP_CONN_ID GCS_BUCKET DATASET_NAME \
  DATAPROC_PROJECT_ID DATAPROC_REGION DATAPROC_TRANSFORM_MAIN_PY DATAPROC_DQ_MAIN_PY \
  IDEMPOTENCY_MODE
do
  echo "[$k]"
  airflow variables get "$k" || true
done
'

