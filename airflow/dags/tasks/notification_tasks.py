"""
Notification task builders for Airflow DAGs.

This module provides functions to create pre-configured notification tasks
for success and failure alerts.
"""

from functools import partial
from typing import Optional

from airflow.providers.standard.operators.python import PythonOperator
from airflow.task.trigger_rule import TriggerRule

from common.notifications.slack import send_success_notification, send_failure_notification


def create_success_notification_task(
    task_id: str,
    dataset: str,
    bucket_name: str,
    webhook_url: str,
    report_url: Optional[str] = None,
    **kwargs
) -> PythonOperator:
    """
    Create a task to send success notification.

    Args:
        task_id: Task ID
        dataset: Dataset name (e.g., 'orders', 'customers')
        bucket_name: GCS bucket name
        webhook_url: Slack webhook URL
        report_url: URL to Great Expectations report (optional)
        **kwargs: Additional arguments passed to PythonOperator

    Returns:
        PythonOperator that sends success notification

    Note:
        Should be run with trigger_rule=TriggerRule.ALL_SUCCESS to only
        notify on successful completion.
    """
    if not report_url:
        report_url = f"https://storage.googleapis.com/{bucket_name}/monitoring/data-docs/index.html"

    return PythonOperator(
        task_id=task_id,
        python_callable=partial(
            send_success_notification,
            webhook_url=webhook_url,
            dataset=dataset,
            bucket=bucket_name,
            report_url=report_url
        ),
        trigger_rule=TriggerRule.ALL_SUCCESS,
        **kwargs
    )


def create_failure_notification_task(
    task_id: str,
    dataset: str,
    bucket_name: str,
    webhook_url: str,
    error: Optional[str] = None,
    **kwargs
) -> PythonOperator:
    """
    Create a task to send failure notification.

    Args:
        task_id: Task ID
        dataset: Dataset name (e.g., 'orders', 'customers')
        bucket_name: GCS bucket name
        webhook_url: Slack webhook URL
        error: Error message (optional)
        **kwargs: Additional arguments passed to PythonOperator

    Returns:
        PythonOperator that sends failure notification

    Note:
        Should be run with trigger_rule=TriggerRule.ONE_FAILED to only
        notify on failure.
    """
    return PythonOperator(
        task_id=task_id,
        python_callable=partial(
            send_failure_notification,
            webhook_url=webhook_url,
            dataset=dataset,
            bucket=bucket_name,
            error=error
        ),
        trigger_rule=TriggerRule.ONE_FAILED,
        **kwargs
    )
