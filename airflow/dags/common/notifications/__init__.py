"""
알림 관련 유틸리티 함수

Airflow DAG 실패 시 Slack, Discord, Email 등으로 알림을 전송합니다.
"""

# 기존 함수 import
from .slack import SlackNotifier, send_success_notification, send_failure_notification

# 새로운 Airflow callback 함수들 import
from .callbacks import (
    slack_alert_failure,
    slack_alert_success,
    slack_alert_sla_miss,
    smart_alert_failure,
    discord_alert_failure,
    email_alert_failure,
)

__all__ = [
    # 기존 함수
    'SlackNotifier',
    'send_success_notification',
    'send_failure_notification',
    # Airflow callback 함수
    'slack_alert_failure',
    'slack_alert_success',
    'slack_alert_sla_miss',
    'smart_alert_failure',
    'discord_alert_failure',
    'email_alert_failure',
]
