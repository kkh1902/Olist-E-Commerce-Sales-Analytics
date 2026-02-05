from __future__ import annotations

import logging
from datetime import datetime

from airflow import DAG
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.standard.operators.python import PythonOperator

logger = logging.getLogger(__name__)

GCP_CONN_ID = "google_cloud_default"


def _test_gcs_connection() -> None:
    hook = GCSHook(gcp_conn_id=GCP_CONN_ID)
    client = hook.get_conn()
    project = client.project or "unknown"
    logger.info("GCS connection OK. project=%s, conn_id=%s", project, GCP_CONN_ID)


with DAG(
    dag_id="gcs_connection_test",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["gcs", "connection", "test"],
) as dag:
    PythonOperator(
        task_id="test_gcs_connection",
        python_callable=_test_gcs_connection,
    )
