from datetime import datetime
from functools import partial

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import task
from src.hello import hello as hello_fn


def hello_wrapper() -> str:
    # 래퍼 패턴:
    # - 어디에: PythonOperator의 python_callable
    # - 언제: 외부에서 인자를 받지 않고, 내부에서 고정값으로 호출하고 싶을 때
    # - 비유: 카운터 직원이 주문 내용을 미리 정해두고 주방에 그대로 전달하는 방식
    return hello_fn(name="airflow-wrapper")


with DAG(
    dag_id="example_python_operator_basic",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
) as dag:
    start = EmptyOperator(task_id="start")

    hello = PythonOperator(
        task_id="hello",
        # op_kwargs 방식:
        # - 어디에: PythonOperator(op_kwargs={...})
        # - 언제: 함수 시그니처가 hello(name=...)처럼 "이름 있는 인자" 중심일 때
        # - 비유: 택배 송장에 "받는사람=name"처럼 라벨을 붙여 보내는 방식
        python_callable=hello_fn,
        op_kwargs={"name": "airflow"},
    )

    hello_with_args = PythonOperator(
        task_id="hello_with_args",
        # op_args 방식:
        # - 어디에: PythonOperator(op_args=[...])
        # - 언제: 함수가 위치 인자 순서가 명확하고 간단할 때
        # - 비유: 번호표 순서대로 전달(첫 번째 칸, 두 번째 칸)하는 방식
        python_callable=hello_fn,
        op_args=["airflow-op-args"],
    )

    hello_with_wrapper = PythonOperator(
        task_id="hello_with_wrapper",
        # wrapper 함수 방식:
        # - 어디에: PythonOperator(python_callable=hello_wrapper)
        # - 언제: 호출 전처리/후처리 로직을 넣거나, 내부에서 인자 조합이 필요할 때
        # - 비유: 비서가 회의 전에 자료를 정리해 대표에게 전달하는 방식
        python_callable=hello_wrapper,
    )

    hello_with_partial = PythonOperator(
        task_id="hello_with_partial",
        # partial 방식:
        # - 어디에: PythonOperator(python_callable=partial(...))
        # - 언제: 기존 함수를 유지한 채 일부 인자만 고정하고 재사용하고 싶을 때
        # - 비유: 자주 쓰는 설정을 즐겨찾기 프리셋으로 저장해 두는 방식
        python_callable=partial(hello_fn, name="airflow-partial"),
    )

    @task(task_id="hello_taskflow")
    def hello_taskflow(name: str) -> str:
        # TaskFlow 방식:
        # - 어디에: @task 데코레이터 함수
        # - 언제: Airflow 2+에서 파이썬 함수 중심으로 DAG를 더 직관적으로 작성할 때
        # - 비유: 체크리스트(함수) 자체가 작업 지시서(태스크)가 되는 방식
        return hello_fn(name=name)

    hello_taskflow_task = hello_taskflow(name="airflow-taskflow")

    end = EmptyOperator(task_id="end")

    start >> hello >> hello_with_args >> hello_with_wrapper >> hello_with_partial
    hello_with_partial >> hello_taskflow_task >> end
