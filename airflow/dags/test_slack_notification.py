"""
Slack 알림 테스트 DAG

사용법:
    airflow dags trigger test_slack_notification
"""
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from common.notifications import slack_alert_failure, slack_alert_success


def fail_task():
    """의도적으로 실패하는 태스크 (알림 테스트용)"""
    raise Exception("🧪 Slack 알림 테스트: 이것은 의도적인 실패입니다!")


def success_task():
    """성공하는 태스크 (성공 알림 테스트용)"""
    print("✅ 태스크 성공!")
    return "Success"


with DAG(
    dag_id='test_slack_notification',
    description='Slack 알림 기능 테스트용 DAG',
    start_date=datetime(2024, 1, 1),
    schedule=None,  # 수동 트리거만
    catchup=False,
    tags=['test', 'slack', 'notification'],
) as dag:

    # 실패 알림 테스트
    test_failure = PythonOperator(
        task_id='test_failure_notification',
        python_callable=fail_task,
        on_failure_callback=slack_alert_failure,
        retries=0,  # 재시도 없이 바로 실패
    )

    # 성공 알림 테스트 (선택적)
    test_success = PythonOperator(
        task_id='test_success_notification',
        python_callable=success_task,
        on_success_callback=slack_alert_success,
    )

    # 독립적으로 실행 (의존성 없음)
    # test_failure와 test_success는 병렬로 실행
