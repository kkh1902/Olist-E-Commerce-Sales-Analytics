#!/usr/bin/env bash
set -euo pipefail

# Dev 환경 bootstrap
# 사용: bash scripts/bootstrap_dev.sh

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

PROJECT_ID="${GCP_PROJECT_ID:?GCP_PROJECT_ID is required in .env.dev}"
CONN_ID="${GCP_CONN_ID:?GCP_CONN_ID is required in .env.dev}"
BUCKET="${GCS_BUCKET:?GCS_BUCKET is required in .env.dev}"
DATASET="${BQ_DATASET:?BQ_DATASET is required in .env.dev}"
KEY_PATH="${GCP_KEY_PATH:-/opt/airflow/cred/dev-sa.json}"

COMPOSE_CMD=(
  docker compose
  -f "${ROOT_DIR}/docker-compose.yaml"
  -f "${ROOT_DIR}/docker-compose.dev.yaml"
  --env-file "${ENV_FILE_PATH}"
)

"${COMPOSE_CMD[@]}" up -d airflow-apiserver

"${COMPOSE_CMD[@]}" exec airflow-apiserver bash -lc "airflow connections delete ${CONN_ID} || true"
"${COMPOSE_CMD[@]}" exec airflow-apiserver bash -lc "airflow connections add ${CONN_ID} \
  --conn-type google_cloud_platform \
  --conn-extra '{\"extra__google_cloud_platform__project\":\"${PROJECT_ID}\",\"extra__google_cloud_platform__key_path\":\"${KEY_PATH}\"}'"

"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow variables set ACTIVE_ENV dev
"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow variables set GCP_PROJECT_ID "${PROJECT_ID}"
"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow variables set GCP_CONN_ID_DEV "${CONN_ID}"
"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow variables set GCS_BUCKET_DEV "${BUCKET}"
"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow variables set BQ_DATASET_DEV "${DATASET}"

"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow connections get "${CONN_ID}"
"${COMPOSE_CMD[@]}" exec airflow-apiserver airflow variables get ACTIVE_ENV
