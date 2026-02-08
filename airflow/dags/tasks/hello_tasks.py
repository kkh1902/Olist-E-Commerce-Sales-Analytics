"""
Hello 태스크 관련 함수
"""
import logging
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

logger = logging.getLogger(__name__)


def say_hello(name: str = 'Airflow') -> str:
    """
    간단한 인사 메시지 반환

    Args:
        name: 인사할 이름

    Returns:
        인사 메시지
    """
    message = f'Hello {name}'
    logger.info(message)
    return message


def hello_with_context(**context) -> dict:
    """
    Airflow context를 사용하는 Hello 함수

    Args:
        **context: Airflow context

    Returns:
        실행 정보 딕셔너리
    """
    ds = context.get('ds')
    ti = context.get('task_instance')

    logger.info(f"Hello from task: {ti.task_id}")
    logger.info(f"Execution date: {ds}")

    result = {
        'message': f'Hello from {ti.task_id}',
        'execution_date': ds,
        'status': 'success',
    }

    return result


def create_hello_task(
    task_id: str = 'hello',
    name: str = 'Airflow',
    success_callback=None,
) -> PythonOperator:
    """
    Hello 태스크 생성 (Slack 알림 포함)

    Args:
        task_id: 태스크 ID
        name: 인사할 이름

    Returns:
        PythonOperator 태스크
    """
    return PythonOperator(
        task_id=task_id,
        python_callable=say_hello,
        op_kwargs={'name': name},
        trigger_rule=TriggerRule.ALL_SUCCESS,
        on_success_callback=success_callback,
    )
