"""
Slack notification utilities for Airflow DAGs.

This module provides functions for sending notifications to Slack
via webhooks.
"""

import logging
from typing import Optional

import requests

logger = logging.getLogger(__name__)


class SlackNotifier:
    """
    Slack notification manager.

    This class handles sending various types of notifications to Slack.
    """

    def __init__(self, webhook_url: Optional[str] = None):
        """
        Initialize Slack notifier.

        Args:
            webhook_url: Slack webhook URL (optional)
        """
        self.webhook_url = webhook_url

    def send_message(self, text: str) -> bool:
        """
        Send a message to Slack.

        Args:
            text: Message text (supports Slack markdown)

        Returns:
            True if successful, False otherwise
        """
        if not self.webhook_url:
            logger.warning("Slack webhook URL is not set; skipping notification.")
            return False

        try:
            resp = requests.post(
                self.webhook_url,
                json={"text": text},
                timeout=10
            )

            if resp.status_code >= 400:
                logger.error(f"Slack webhook failed: {resp.status_code} {resp.text}")
                return False

            logger.info("✅ Slack notification sent successfully")
            return True

        except Exception as e:
            logger.error(f"Slack webhook error: {str(e)}")
            return False

    def send_success(self, dataset: str, bucket: str, report_url: Optional[str] = None) -> bool:
        """
        Send success notification.

        Args:
            dataset: Dataset name (e.g., 'orders')
            bucket: GCS bucket name
            report_url: URL to Great Expectations report (optional)

        Returns:
            True if successful, False otherwise
        """
        lines = [
            ":white_check_mark: *Parquet Transform Completed*",
            f"Dataset: {dataset}",
            f"Location: gs://{bucket}/processed/{dataset}/",
        ]

        if report_url:
            lines.append(f"Report: {report_url}")

        message = "\n".join(lines)
        return self.send_message(message)

    def send_failure(self, dataset: str, bucket: str, error: Optional[str] = None) -> bool:
        """
        Send failure notification.

        Args:
            dataset: Dataset name (e.g., 'orders')
            bucket: GCS bucket name
            error: Error message (optional)

        Returns:
            True if successful, False otherwise
        """
        lines = [
            ":rotating_light: *Parquet Validation Failed*",
            f"Dataset: {dataset}",
        ]

        if error:
            lines.append(f"Error: {error}")

        lines.append(f"Check: https://storage.googleapis.com/{bucket}/monitoring/data-docs/index.html")

        message = "\n".join(lines)
        return self.send_message(message)


def send_success_notification(
    webhook_url: str,
    dataset: str,
    bucket: str,
    report_url: Optional[str] = None,
    **context
) -> None:
    """
    Send success notification to Slack.

    This is a convenience function for use in PythonOperator.

    Args:
        webhook_url: Slack webhook URL
        dataset: Dataset name
        bucket: GCS bucket name
        report_url: URL to Great Expectations report (optional)
        **context: Airflow context
    """
    logger.info("=" * 60)
    logger.info(f"✅ Parquet Transform Completed")
    logger.info(f"Dataset: {dataset}")
    logger.info(f"Location: gs://{bucket}/processed/{dataset}/")
    if report_url:
        logger.info(f"Report: {report_url}")
    logger.info("=" * 60)

    notifier = SlackNotifier(webhook_url)
    notifier.send_success(dataset, bucket, report_url)


def send_failure_notification(
    webhook_url: str,
    dataset: str,
    bucket: str,
    error: Optional[str] = None,
    **context
) -> None:
    """
    Send failure notification to Slack.

    This is a convenience function for use in PythonOperator.

    Args:
        webhook_url: Slack webhook URL
        dataset: Dataset name
        bucket: GCS bucket name
        error: Error message (optional)
        **context: Airflow context
    """
    logger.error("=" * 60)
    logger.error(f"🚨 Parquet Validation Failed")
    logger.error(f"Dataset: {dataset}")
    if error:
        logger.error(f"Error: {error}")
    logger.error(f"Check: https://storage.googleapis.com/{bucket}/monitoring/data-docs/index.html")
    logger.error("=" * 60)

    notifier = SlackNotifier(webhook_url)
    notifier.send_failure(dataset, bucket, error)
