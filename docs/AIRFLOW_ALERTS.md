# Airflow 에러 알림 설정 가이드

## 개요

Airflow DAG 실패 시 즉시 알림을 받아 빠르게 대응할 수 있도록 설정하는 방법을 안내합니다.

## 알림 방법 비교

| 방법 | 난이도 | 실시간성 | 실무 활용도 | 추천 |
|------|--------|---------|------------|------|
| Email | ⭐ 쉬움 | 중간 | ⭐⭐⭐ | 기본 |
| Slack | ⭐⭐ 보통 | 높음 | ⭐⭐⭐⭐⭐ | ✅ 강력 추천 |
| Discord | ⭐⭐ 보통 | 높음 | ⭐⭐⭐ | 팀 사용 시 |
| Telegram | ⭐⭐ 보통 | 높음 | ⭐⭐ | 개인 프로젝트 |
| PagerDuty | ⭐⭐⭐ 어려움 | 매우 높음 | ⭐⭐⭐⭐ | 대규모 조직 |
| Custom Webhook | ⭐⭐⭐ 어려움 | 높음 | ⭐⭐⭐⭐ | 커스텀 필요 시 |

---

## 1. Email 알림 (가장 기본)

### 1.1 SMTP 설정

**airflow.cfg** 또는 **docker-compose.yaml**에 설정:

```yaml
# docker-compose.yaml
environment:
  # SMTP 설정 (Gmail 예시)
  AIRFLOW__SMTP__SMTP_HOST: 'smtp.gmail.com'
  AIRFLOW__SMTP__SMTP_STARTTLS: 'True'
  AIRFLOW__SMTP__SMTP_SSL: 'False'
  AIRFLOW__SMTP__SMTP_USER: 'your-email@gmail.com'
  AIRFLOW__SMTP__SMTP_PASSWORD: 'your-app-password'  # Gmail 앱 비밀번호
  AIRFLOW__SMTP__SMTP_PORT: '587'
  AIRFLOW__SMTP__SMTP_MAIL_FROM: 'airflow@example.com'
```

### 1.2 DAG에서 Email 설정

```python
from datetime import datetime, timedelta
from airflow import DAG

default_args = {
    'owner': 'airflow',
    'email': ['team@example.com', 'data-engineer@example.com'],
    'email_on_failure': True,
    'email_on_retry': True,
    'email_on_success': False,  # 성공 시 알림 안 받음 (선택)
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='csv_to_parquet_multi_dataset',
    default_args=default_args,
    ...
) as dag:
    ...
```

### 1.3 Gmail 앱 비밀번호 생성

1. Google 계정 → 보안 → 2단계 인증 활성화
2. 앱 비밀번호 생성
3. 생성된 16자리 비밀번호를 `AIRFLOW__SMTP__SMTP_PASSWORD`에 설정

---

## 2. Slack 알림 (⭐ 실무 추천)

### 2.1 Slack Webhook URL 생성

1. Slack 워크스페이스 → Apps → Incoming Webhooks 검색
2. Add to Slack
3. 채널 선택 (예: #data-alerts)
4. Webhook URL 복사 (https://hooks.slack.com/services/...)

### 2.2 Airflow Connection 설정

```bash
# Airflow UI에서: Admin → Connections → Add Connection
# 또는 CLI로 설정
airflow connections add 'slack_conn' \
    --conn-type 'http' \
    --conn-host 'https://hooks.slack.com/services' \
    --conn-password '/YOUR/WEBHOOK/PATH'
```

### 2.3 Slack 알림 함수 작성

**airflow/dags/common/notifications.py**

```python
"""
알림 관련 유틸리티 함수
"""
from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook
from airflow.models import TaskInstance
import logging

logger = logging.getLogger(__name__)


def slack_alert_failure(context):
    """
    태스크 실패 시 Slack 알림

    Args:
        context: Airflow context
    """
    ti: TaskInstance = context.get('task_instance')
    dag_id = ti.dag_id
    task_id = ti.task_id
    execution_date = context.get('execution_date')
    log_url = ti.log_url

    # 에러 메시지 추출
    exception = context.get('exception')
    error_msg = str(exception) if exception else "Unknown error"

    # Slack 메시지 포맷
    slack_msg = f"""
:x: *Airflow Task Failed*

*DAG*: `{dag_id}`
*Task*: `{task_id}`
*Execution Date*: `{execution_date}`
*Error*: {error_msg}

<{log_url}|View Logs>
    """.strip()

    try:
        slack_hook = SlackWebhookHook(
            http_conn_id='slack_conn',
            message=slack_msg,
            username='Airflow Alert',
            icon_emoji=':airflow:',
        )
        slack_hook.execute()
    except Exception as e:
        logger.error(f"Failed to send Slack notification: {e}")


def slack_alert_success(context):
    """
    태스크 성공 시 Slack 알림 (선택적)

    Args:
        context: Airflow context
    """
    ti: TaskInstance = context.get('task_instance')
    dag_id = ti.dag_id
    task_id = ti.task_id
    execution_date = context.get('execution_date')

    slack_msg = f"""
:white_check_mark: *Airflow Task Succeeded*

*DAG*: `{dag_id}`
*Task*: `{task_id}`
*Execution Date*: `{execution_date}`
    """.strip()

    try:
        slack_hook = SlackWebhookHook(
            http_conn_id='slack_conn',
            message=slack_msg,
            username='Airflow Alert',
            icon_emoji=':airflow:',
        )
        slack_hook.execute()
    except Exception as e:
        logger.error(f"Failed to send Slack notification: {e}")


def slack_alert_sla_miss(context):
    """
    SLA 미달 시 Slack 알림

    Args:
        context: Airflow context
    """
    dag_id = context.get('dag').dag_id
    task_id = context.get('task').task_id

    slack_msg = f"""
:warning: *SLA Missed*

*DAG*: `{dag_id}`
*Task*: `{task_id}`

Task exceeded its SLA deadline.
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
```

### 2.4 DAG에 Slack 알림 적용

```python
from datetime import datetime, timedelta
from airflow import DAG
from common.notifications import slack_alert_failure, slack_alert_sla_miss

default_args = {
    'owner': 'airflow',
    'on_failure_callback': slack_alert_failure,  # 실패 시 Slack 알림
    'sla_miss_callback': slack_alert_sla_miss,    # SLA 미달 시 알림
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='csv_to_parquet_multi_dataset',
    default_args=default_args,
    ...
) as dag:
    ...
```

---

## 3. Discord 알림

### 3.1 Discord Webhook 생성

1. Discord 서버 → 채널 설정 → 연동
2. Webhook 생성
3. Webhook URL 복사

### 3.2 Discord 알림 함수

**airflow/dags/common/notifications.py**

```python
import requests
import logging

logger = logging.getLogger(__name__)


def discord_alert_failure(context):
    """
    태스크 실패 시 Discord 알림

    Args:
        context: Airflow context
    """
    ti = context.get('task_instance')
    dag_id = ti.dag_id
    task_id = ti.task_id
    execution_date = context.get('execution_date')
    log_url = ti.log_url
    exception = context.get('exception')
    error_msg = str(exception) if exception else "Unknown error"

    # Discord webhook URL (환경 변수나 Airflow Variable에서 가져오기)
    webhook_url = "https://discord.com/api/webhooks/YOUR_WEBHOOK_URL"

    # Discord 메시지 포맷
    data = {
        "username": "Airflow Alert",
        "embeds": [{
            "title": "❌ Airflow Task Failed",
            "color": 15158332,  # 빨간색
            "fields": [
                {"name": "DAG", "value": dag_id, "inline": True},
                {"name": "Task", "value": task_id, "inline": True},
                {"name": "Execution Date", "value": str(execution_date)},
                {"name": "Error", "value": error_msg[:1000]},  # Discord 제한
            ],
            "footer": {"text": "Airflow Notification"},
            "url": log_url
        }]
    }

    try:
        response = requests.post(webhook_url, json=data)
        response.raise_for_status()
    except Exception as e:
        logger.error(f"Failed to send Discord notification: {e}")
```

---

## 4. Telegram 알림

### 4.1 Telegram Bot 생성

1. Telegram에서 @BotFather 검색
2. `/newbot` 명령어로 봇 생성
3. Bot Token 저장
4. 채팅방 ID 확인:
   ```bash
   curl https://api.telegram.org/bot<YOUR_TOKEN>/getUpdates
   ```

### 4.2 Telegram 알림 함수

```python
import requests
import logging

logger = logging.getLogger(__name__)


def telegram_alert_failure(context):
    """
    태스크 실패 시 Telegram 알림

    Args:
        context: Airflow context
    """
    ti = context.get('task_instance')
    dag_id = ti.dag_id
    task_id = ti.task_id
    execution_date = context.get('execution_date')
    exception = context.get('exception')
    error_msg = str(exception) if exception else "Unknown error"

    # Telegram 설정
    bot_token = "YOUR_BOT_TOKEN"
    chat_id = "YOUR_CHAT_ID"

    # 메시지 포맷
    message = f"""
❌ *Airflow Task Failed*

*DAG*: `{dag_id}`
*Task*: `{task_id}`
*Execution Date*: `{execution_date}`
*Error*: {error_msg}
    """

    url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
    data = {
        "chat_id": chat_id,
        "text": message,
        "parse_mode": "Markdown"
    }

    try:
        response = requests.post(url, data=data)
        response.raise_for_status()
    except Exception as e:
        logger.error(f"Failed to send Telegram notification: {e}")
```

---

## 5. 다중 알림 설정 (실무 추천)

### 5.1 여러 알림 채널 동시 사용

```python
from common.notifications import (
    slack_alert_failure,
    discord_alert_failure,
    telegram_alert_failure,
)


def multi_alert_failure(context):
    """
    여러 채널로 동시 알림

    Args:
        context: Airflow context
    """
    # Slack 알림 (주 채널)
    slack_alert_failure(context)

    # 중요한 DAG의 경우 추가 알림
    dag_id = context.get('task_instance').dag_id
    if 'critical' in dag_id or 'production' in dag_id:
        telegram_alert_failure(context)  # 개인 알림


default_args = {
    'owner': 'airflow',
    'on_failure_callback': multi_alert_failure,
    ...
}
```

---

## 6. 고급 알림 설정

### 6.1 조건부 알림

```python
def smart_alert_failure(context):
    """
    조건에 따라 다른 알림 전송

    Args:
        context: Airflow context
    """
    ti = context.get('task_instance')
    dag_id = ti.dag_id
    task_id = ti.task_id
    try_number = ti.try_number
    max_tries = ti.max_tries

    # 재시도 중에는 알림 안 보냄
    if try_number < max_tries:
        return

    # 특정 에러만 알림
    exception = context.get('exception')
    if exception and 'connection timeout' in str(exception).lower():
        # 일시적인 네트워크 에러는 무시
        return

    # 중요 DAG만 알림
    critical_dags = ['csv_to_parquet_multi_dataset', 'daily_etl']
    if dag_id in critical_dags:
        slack_alert_failure(context)
```

### 6.2 알림 빈도 제한 (Rate Limiting)

```python
from datetime import datetime, timedelta
from airflow.models import Variable
import json


def rate_limited_alert(context):
    """
    알림 빈도 제한 (같은 에러 1시간에 1번만)

    Args:
        context: Airflow context
    """
    ti = context.get('task_instance')
    key = f"alert_{ti.dag_id}_{ti.task_id}"

    try:
        # 마지막 알림 시간 확인
        last_alert_data = Variable.get(key, default_var='{}')
        last_alert = json.loads(last_alert_data)
        last_time = datetime.fromisoformat(last_alert.get('time', '2000-01-01'))

        # 1시간 이내면 스킵
        if datetime.now() - last_time < timedelta(hours=1):
            return
    except:
        pass

    # 알림 전송
    slack_alert_failure(context)

    # 알림 시간 저장
    Variable.set(key, json.dumps({
        'time': datetime.now().isoformat(),
        'dag_id': ti.dag_id,
        'task_id': ti.task_id,
    }))
```

### 6.3 알림 템플릿 (더 예쁘게)

```python
def formatted_slack_alert(context):
    """
    포맷팅된 Slack 알림 (Blocks API 사용)

    Args:
        context: Airflow context
    """
    ti = context.get('task_instance')
    dag_id = ti.dag_id
    task_id = ti.task_id
    execution_date = context.get('execution_date')
    log_url = ti.log_url
    exception = context.get('exception')

    # Slack Blocks 포맷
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
                {"type": "mrkdwn", "text": f"*Date:*\n{execution_date}"},
                {"type": "mrkdwn", "text": f"*Try:*\n{ti.try_number}/{ti.max_tries}"},
            ]
        },
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": f"*Error:*\n```{str(exception)[:500]}```"
            }
        },
        {
            "type": "actions",
            "elements": [
                {
                    "type": "button",
                    "text": {"type": "plain_text", "text": "View Logs"},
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
    except Exception as e:
        logger.error(f"Failed to send Slack notification: {e}")
```

---

## 7. 환경 변수 설정

### 7.1 .env 파일

```bash
# Slack
SLACK_WEBHOOK_URL=https://hooks.slack.com/services/YOUR/WEBHOOK/URL

# Discord
DISCORD_WEBHOOK_URL=https://discord.com/api/webhooks/YOUR_WEBHOOK_URL

# Telegram
TELEGRAM_BOT_TOKEN=YOUR_BOT_TOKEN
TELEGRAM_CHAT_ID=YOUR_CHAT_ID

# Email
SMTP_HOST=smtp.gmail.com
SMTP_USER=your-email@gmail.com
SMTP_PASSWORD=your-app-password
```

### 7.2 Airflow Variables 사용

```python
from airflow.models import Variable

def get_notification_config():
    """알림 설정 가져오기"""
    return {
        'slack_webhook': Variable.get('slack_webhook_url', default_var=''),
        'discord_webhook': Variable.get('discord_webhook_url', default_var=''),
        'telegram_token': Variable.get('telegram_bot_token', default_var=''),
        'telegram_chat_id': Variable.get('telegram_chat_id', default_var=''),
    }
```

---

## 8. 실무 Best Practices

### 8.1 알림 우선순위

```python
# 우선순위별 알림 전략
NOTIFICATION_STRATEGY = {
    'critical': {
        'channels': ['slack', 'telegram', 'email'],  # 모든 채널
        'retry_alert': True,  # 재시도 시에도 알림
    },
    'high': {
        'channels': ['slack', 'email'],
        'retry_alert': False,
    },
    'normal': {
        'channels': ['slack'],
        'retry_alert': False,
    },
    'low': {
        'channels': [],  # 알림 없음
        'retry_alert': False,
    },
}

def priority_based_alert(context, priority='normal'):
    """우선순위 기반 알림"""
    strategy = NOTIFICATION_STRATEGY.get(priority, NOTIFICATION_STRATEGY['normal'])

    ti = context.get('task_instance')
    if ti.try_number < ti.max_tries and not strategy['retry_alert']:
        return  # 재시도 중이고 retry_alert가 False면 스킵

    for channel in strategy['channels']:
        if channel == 'slack':
            slack_alert_failure(context)
        elif channel == 'email':
            send_email_alert(context)
        elif channel == 'telegram':
            telegram_alert_failure(context)
```

### 8.2 알림 그룹화

```python
# 같은 DAG의 여러 태스크가 실패했을 때 하나의 알림으로 그룹화
def grouped_alert_failure(context):
    """실패한 태스크들을 그룹화하여 알림"""
    # 구현 생략 (Variable에 실패 태스크 누적 → 일정 시간 후 한 번에 알림)
    pass
```

---

## 9. 테스트

### 9.1 알림 테스트

```python
# 알림 테스트용 DAG
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from common.notifications import slack_alert_failure


def fail_task():
    """의도적으로 실패하는 태스크"""
    raise Exception("This is a test failure!")


with DAG(
    dag_id='test_notifications',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
) as dag:

    test_fail = PythonOperator(
        task_id='test_failure',
        python_callable=fail_task,
        on_failure_callback=slack_alert_failure,
    )
```

---

## 10. 요약

### 추천 설정 (실무)

1. **Slack**: 주 알림 채널 (팀 전체)
2. **Email**: 백업 알림 (중요 DAG만)
3. **Telegram**: 개인 알림 (critical DAG만)

### 설정 우선순위

1. ✅ Slack 알림 설정 (가장 먼저)
2. ✅ 조건부 알림 (재시도 중에는 스킵)
3. ✅ 알림 템플릿 (보기 좋게)
4. ⭐ 알림 빈도 제한 (중복 방지)
5. ⭐ 우선순위별 전략 (중요도에 따라)

### 다음 파일 수정

실제 DAG에 적용:
```python
# airflow/dags/csv_to_parquet.py
from common.notifications import slack_alert_failure

default_args = {
    'owner': 'airflow',
    'on_failure_callback': slack_alert_failure,  # 이것만 추가!
    ...
}
```

간단합니다! 🚀
