from __future__ import annotations

import logging
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

logger = logging.getLogger(__name__)


def _say_hello() -> None:
    logger.info("Hello from Airflow!")


with DAG(
    dag_id="hello",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["example"],
) as dag:
    PythonOperator(
        task_id="say_hello",
        python_callable=_say_hello,
    )
