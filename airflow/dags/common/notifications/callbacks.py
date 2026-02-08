"""
Airflow Callback 함수들

DAG 실패/성공 시 호출되는 콜백 함수들입니다.
"""
import logging
from typing import Dict, Any
from airflow.models import TaskInstance

logger = logging.getLogger(__name__)


def slack_alert_failure(context: Dict[str, Any]) -> None:
    """
    태스크 실패 시 Slack 알림 (Airflow Provider 사용)

    Args:
        context: Airflow context
    """
    try:
        from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook
    except ImportError:
        logger.warning("Slack provider not installed. Install with: pip install apache-airflow-providers-slack")
        return

    ti: TaskInstance = context.get('task_instance')
    dag_id = ti.dag_id
    task_id = ti.task_id
    execution_date = context.get('execution_date')
    log_url = ti.log_url

    # 에러 메시지 추출
    exception = context.get('exception')
    error_msg = str(exception) if exception else "Unknown error"

    # 에러 메시지가 너무 길면 자르기
    if len(error_msg) > 500:
        error_msg = error_msg[:500] + "..."

    # Slack Blocks 포맷 (더 예쁨)
    blocks = [
        {
            "type": "header",
            "text": {
                "type": "plain_text",
                "text": "❌ Airflow Task Failed",
                "emoji": True
            }
        },
        {
            "type": "section",
            "fields": [
                {"type": "mrkdwn", "text": f"*DAG:*\n`{dag_id}`"},
                {"type": "mrkdwn", "text": f"*Task:*\n`{task_id}`"},
                {"type": "mrkdwn", "text": f"*실행 일시:*\n{execution_date}"},
                {"type": "mrkdwn", "text": f"*시도:*\n{ti.try_number}/{ti.max_tries}"},
            ]
        },
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": f"*에러:*\n```{error_msg}```"
            }
        },
        {
            "type": "actions",
            "elements": [
                {
                    "type": "button",
                    "text": {"type": "plain_text", "text": "로그 보기"},
                    "url": log_url,
                    "style": "danger"
                }
            ]
        }
    ]

    try:
        slack_hook = SlackWebhookHook(
            http_conn_id='slack_conn',
            blocks=blocks,
            username='Airflow Alert',
        )
        slack_hook.execute()
        logger.info(f"Slack alert sent for {dag_id}.{task_id}")
    except Exception as e:
        logger.error(f"Failed to send Slack notification: {e}")
        # Slack 실패해도 DAG는 계속 진행


def slack_alert_success(context: Dict[str, Any]) -> None:
    """
    태스크 성공 시 Slack 알림 (선택적)

    Args:
        context: Airflow context
    """
    try:
        from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook
    except ImportError:
        logger.warning("Slack provider not installed")
        return

    ti: TaskInstance = context.get('task_instance')
    dag_id = ti.dag_id
    task_id = ti.task_id
    execution_date = context.get('execution_date')
    duration = ti.duration if ti.duration else 0

    blocks = [
        {
            "type": "header",
            "text": {
                "type": "plain_text",
                "text": "✅ Airflow Task Succeeded",
                "emoji": True
            }
        },
        {
            "type": "section",
            "fields": [
                {"type": "mrkdwn", "text": f"*DAG:*\n`{dag_id}`"},
                {"type": "mrkdwn", "text": f"*Task:*\n`{task_id}`"},
                {"type": "mrkdwn", "text": f"*실행 일시:*\n{execution_date}"},
                {"type": "mrkdwn", "text": f"*소요 시간:*\n{duration:.2f}초"},
            ]
        },
    ]

    try:
        slack_hook = SlackWebhookHook(
            http_conn_id='slack_conn',
            blocks=blocks,
            username='Airflow Alert',
        )
        slack_hook.execute()
        logger.info(f"Slack success alert sent for {dag_id}.{task_id}")
    except Exception as e:
        logger.error(f"Failed to send Slack notification: {e}")


def slack_alert_sla_miss(dag, task_list, blocking_task_list, slas, blocking_tis):
    """
    SLA 미달 시 Slack 알림

    Args:
        dag: DAG object
        task_list: 태스크 리스트
        blocking_task_list: 블로킹 태스크 리스트
        slas: SLA 리스트
        blocking_tis: 블로킹 TaskInstance 리스트
    """
    try:
        from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook
    except ImportError:
        logger.warning("Slack provider not installed")
        return

    slack_msg = f"""
:warning: *SLA Missed*

*DAG*: `{dag.dag_id}`
*Tasks*: {', '.join([f'`{t}`' for t in task_list])}

SLA deadline을 초과했습니다.
    """.strip()

    try:
        slack_hook = SlackWebhookHook(
            http_conn_id='slack_conn',
            message=slack_msg,
            username='Airflow Alert',
            icon_emoji=':warning:',
        )
        slack_hook.execute()
    except Exception as e:
        logger.error(f"Failed to send Slack notification: {e}")


def smart_alert_failure(context: Dict[str, Any]) -> None:
    """
    스마트 알림: 재시도 중에는 알림 안 보냄

    Args:
        context: Airflow context
    """
    ti: TaskInstance = context.get('task_instance')

    # 아직 재시도가 남았으면 알림 안 보냄
    if ti.try_number < ti.max_tries:
        logger.info(f"Skipping alert for {ti.dag_id}.{ti.task_id} (retry {ti.try_number}/{ti.max_tries})")
        return

    # 마지막 시도도 실패했을 때만 알림
    slack_alert_failure(context)


def discord_alert_failure(context: Dict[str, Any]) -> None:
    """
    태스크 실패 시 Discord 알림

    Args:
        context: Airflow context
    """
    import requests
    from airflow.models import Variable

    ti: TaskInstance = context.get('task_instance')
    dag_id = ti.dag_id
    task_id = ti.task_id
    execution_date = context.get('execution_date')
    log_url = ti.log_url
    exception = context.get('exception')
    error_msg = str(exception) if exception else "Unknown error"

    # Discord webhook URL (Airflow Variable에서 가져오기)
    try:
        webhook_url = Variable.get('discord_webhook_url')
    except:
        logger.warning("Discord webhook URL not configured in Airflow Variables")
        return

    # 에러 메시지 길이 제한
    if len(error_msg) > 1000:
        error_msg = error_msg[:1000] + "..."

    # Discord 메시지 포맷
    data = {
        "username": "Airflow Alert",
        "embeds": [{
            "title": "❌ Airflow Task Failed",
            "color": 15158332,  # 빨간색
            "fields": [
                {"name": "DAG", "value": dag_id, "inline": True},
                {"name": "Task", "value": task_id, "inline": True},
                {"name": "실행 일시", "value": str(execution_date)},
                {"name": "시도", "value": f"{ti.try_number}/{ti.max_tries}", "inline": True},
                {"name": "에러", "value": f"```{error_msg}```"},
            ],
            "footer": {"text": "Airflow Notification"},
            "url": log_url
        }]
    }

    try:
        response = requests.post(webhook_url, json=data)
        response.raise_for_status()
        logger.info(f"Discord alert sent for {dag_id}.{task_id}")
    except Exception as e:
        logger.error(f"Failed to send Discord notification: {e}")


def email_alert_failure(context: Dict[str, Any]) -> None:
    """
    태스크 실패 시 Email 알림 (커스텀)

    Args:
        context: Airflow context

    Note:
        기본 email_on_failure를 사용하는 것을 추천합니다.
        이 함수는 커스텀 포맷이 필요할 때만 사용하세요.
    """
    from airflow.utils.email import send_email

    ti: TaskInstance = context.get('task_instance')
    dag_id = ti.dag_id
    task_id = ti.task_id
    execution_date = context.get('execution_date')
    log_url = ti.log_url
    exception = context.get('exception')

    subject = f"❌ Airflow Task Failed: {dag_id}.{task_id}"
    html_content = f"""
    <html>
    <body>
        <h2 style="color: #d32f2f;">Airflow Task Failed</h2>
        <table style="border-collapse: collapse; width: 100%;">
            <tr>
                <td style="padding: 8px; border: 1px solid #ddd;"><strong>DAG</strong></td>
                <td style="padding: 8px; border: 1px solid #ddd;">{dag_id}</td>
            </tr>
            <tr>
                <td style="padding: 8px; border: 1px solid #ddd;"><strong>Task</strong></td>
                <td style="padding: 8px; border: 1px solid #ddd;">{task_id}</td>
            </tr>
            <tr>
                <td style="padding: 8px; border: 1px solid #ddd;"><strong>실행 일시</strong></td>
                <td style="padding: 8px; border: 1px solid #ddd;">{execution_date}</td>
            </tr>
            <tr>
                <td style="padding: 8px; border: 1px solid #ddd;"><strong>시도</strong></td>
                <td style="padding: 8px; border: 1px solid #ddd;">{ti.try_number}/{ti.max_tries}</td>
            </tr>
        </table>
        <h3>에러 메시지:</h3>
        <pre style="background-color: #f5f5f5; padding: 10px; border-radius: 5px;">{exception}</pre>
        <p><a href="{log_url}" style="color: #1976d2;">로그 보기</a></p>
    </body>
    </html>
    """

    try:
        send_email(
            to=context.get('task').email or ['admin@example.com'],
            subject=subject,
            html_content=html_content,
        )
        logger.info(f"Email alert sent for {dag_id}.{task_id}")
    except Exception as e:
        logger.error(f"Failed to send email notification: {e}")
