"""
Simple Hello DAG for testing task wiring.
"""

from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.empty import EmptyOperator

from common.notifications import slack_alert_success
from tasks.hello_tasks import create_hello_task


with DAG(
    dag_id='hello_test_dag',
    description='Test DAG with hello task wiring',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['test', 'hello'],
) as dag:
    start = EmptyOperator(task_id='start')

    hello = create_hello_task(
        task_id='hello',
        name="higihun",
    )

    end = EmptyOperator(task_id='end')

    start >> hello >> end
