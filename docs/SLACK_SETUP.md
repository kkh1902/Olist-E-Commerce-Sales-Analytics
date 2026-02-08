# Slack 알림 설정 가이드

## 빠른 시작 (5분)

### 1단계: Slack Webhook URL 생성 (2분)

1. **Slack 워크스페이스 로그인**
   - https://slack.com/

2. **Incoming Webhooks 앱 추가**
   - 워크스페이스에서 Apps 클릭
   - "Incoming Webhooks" 검색
   - "Add to Slack" 클릭

3. **채널 선택**
   - 알림을 받을 채널 선택 (예: `#data-alerts` 또는 `#airflow-alerts`)
   - 없으면 새로 만들기 추천: `#data-alerts`

4. **Webhook URL 복사**
   ```
   https://hooks.slack.com/services/T00000000/B00000000/XXXXXXXXXXXX
   ```
   - 이 URL을 안전하게 저장

### 2단계: Airflow Connection 설정 (2분)

#### 방법 1: Airflow UI (추천)

1. Airflow UI 접속: http://localhost:8080
2. Admin → Connections 클릭
3. "+" 버튼 클릭 (Add a new record)
4. 다음 값 입력:
   - **Connection Id**: `slack_conn`
   - **Connection Type**: `HTTP`
   - **Host**: `https://hooks.slack.com/services`
   - **Password**: Webhook URL의 뒷부분 (T00000000/B00000000/XXXXXXXXXXXX)
5. "Save" 클릭

#### 방법 2: CLI

```bash
# Airflow 컨테이너 접속
docker exec -it airflow-webserver-1 bash

# Connection 추가
airflow connections add 'slack_conn' \
    --conn-type 'http' \
    --conn-host 'https://hooks.slack.com/services' \
    --conn-password 'T00000000/B00000000/XXXXXXXXXXXX'

# 확인
airflow connections get slack_conn
```

#### 방법 3: 환경 변수 (docker-compose.yaml)

```yaml
environment:
  # Slack Connection
  AIRFLOW_CONN_SLACK_CONN: 'http://:T00000000%2FB00000000%2FXXXXXXXXXXXX@https%3A%2F%2Fhooks.slack.com%2Fservices'
```

### 3단계: Slack Provider 설치 (1분)

```bash
# Airflow 컨테이너에 접속
docker exec -it airflow-webserver-1 bash

# Slack provider 설치
pip install apache-airflow-providers-slack

# 설치 확인
pip show apache-airflow-providers-slack
```

또는 **requirements.txt**에 추가:

```txt
apache-airflow-providers-slack>=8.0.0
```

그리고 컨테이너 재빌드:

```bash
docker-compose down
docker-compose up --build -d
```

### 4단계: 테스트 (1분)

#### 방법 1: 테스트 DAG 실행

```bash
# test_slack_notification DAG 생성
# airflow/dags/test_slack_notification.py
```

다음 내용으로 테스트 DAG 생성:

```python
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from common.notifications import slack_alert_failure


def fail_task():
    """의도적으로 실패"""
    raise Exception("Slack 알림 테스트!")


with DAG(
    dag_id='test_slack_notification',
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

실행:

```bash
airflow dags trigger test_slack_notification
```

Slack 채널에서 알림 확인!

#### 방법 2: Python 직접 실행

```python
# test_slack.py
from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook

slack_hook = SlackWebhookHook(
    http_conn_id='slack_conn',
    message='✅ Slack 알림 테스트 성공!',
    username='Airflow Alert',
)
slack_hook.execute()
```

```bash
python test_slack.py
```

---

## 트러블슈팅

### 문제 1: "No module named 'airflow.providers.slack'"

**해결책:**
```bash
pip install apache-airflow-providers-slack
```

### 문제 2: "Connection 'slack_conn' not found"

**해결책:**
```bash
# Connection 확인
airflow connections list | grep slack

# Connection 추가
airflow connections add 'slack_conn' \
    --conn-type 'http' \
    --conn-host 'https://hooks.slack.com/services' \
    --conn-password 'YOUR_WEBHOOK_PATH'
```

### 문제 3: "Unauthorized" 에러

**원인:** Webhook URL이 잘못되었거나 만료됨

**해결책:**
1. Slack에서 Webhook URL 재확인
2. 새 Webhook 생성
3. Airflow Connection 업데이트

### 문제 4: 알림이 안 옴

**체크리스트:**
1. ✅ Slack provider 설치되었나?
2. ✅ Connection이 올바른가?
3. ✅ Webhook URL이 유효한가?
4. ✅ 태스크가 실제로 실패했나?
5. ✅ `on_failure_callback`이 설정되었나?

**로그 확인:**
```bash
# Airflow 로그 확인
docker logs airflow-webserver-1 | grep -i slack
```

---

## 고급 설정

### 1. 여러 채널에 알림

```python
from airflow.models import Variable

# Airflow Variables 설정
# Admin → Variables → Add
# slack_channel_critical: #critical-alerts
# slack_channel_normal: #data-alerts

def multi_channel_alert(context):
    """중요도에 따라 다른 채널로 알림"""
    ti = context.get('task_instance')
    dag_id = ti.dag_id

    # Critical DAG는 별도 채널로
    if 'critical' in dag_id or 'production' in dag_id:
        channel = Variable.get('slack_channel_critical', '#critical-alerts')
    else:
        channel = Variable.get('slack_channel_normal', '#data-alerts')

    # 채널별로 다른 Webhook 사용
    # (각 채널마다 별도 Webhook 생성 필요)
```

### 2. 멘션 추가

```python
def slack_alert_with_mention(context):
    """담당자 멘션 포함"""
    ti = context.get('task_instance')
    owner = ti.task.owner

    # 사용자 ID 매핑 (Slack User ID)
    user_mentions = {
        'airflow': '<@U01234567>',  # Slack User ID
        'data-team': '<!subteam^S01234567>',  # User Group ID
    }

    mention = user_mentions.get(owner, '')

    message = f"{mention} ❌ Task failed: {ti.dag_id}.{ti.task_id}"

    slack_hook = SlackWebhookHook(
        http_conn_id='slack_conn',
        message=message,
    )
    slack_hook.execute()
```

### 3. 조건부 알림

```python
def conditional_alert(context):
    """특정 조건에서만 알림"""
    ti = context.get('task_instance')

    # 특정 DAG만 알림
    if ti.dag_id not in ['csv_to_parquet_multi_dataset', 'critical_etl']:
        return

    # 특정 에러만 알림
    exception = context.get('exception')
    if exception and 'temporary' in str(exception).lower():
        return  # 일시적 에러는 무시

    slack_alert_failure(context)
```

---

## 실무 예시

### 예시 1: 데이터 파이프라인 알림

```python
# airflow/dags/csv_to_parquet.py
from common.notifications import smart_alert_failure

default_args = {
    'owner': 'data-team',
    'on_failure_callback': smart_alert_failure,  # 재시도 후에만 알림
    'retries': 2,
}
```

### 예시 2: Critical DAG

```python
from common.notifications import slack_alert_failure

default_args = {
    'owner': 'data-team',
    'on_failure_callback': slack_alert_failure,  # 즉시 알림
    'retries': 0,  # 재시도 없음
}
```

### 예시 3: 성공 알림도 받기

```python
from common.notifications import slack_alert_failure, slack_alert_success

# 중요 DAG의 경우
task = PythonOperator(
    task_id='critical_task',
    python_callable=some_function,
    on_failure_callback=slack_alert_failure,
    on_success_callback=slack_alert_success,  # 성공도 알림
)
```

---

## 알림 메시지 커스터마이징

### 기본 메시지

```python
def simple_alert(context):
    """간단한 메시지"""
    ti = context.get('task_instance')

    slack_hook = SlackWebhookHook(
        http_conn_id='slack_conn',
        message=f"❌ {ti.dag_id}.{ti.task_id} failed",
    )
    slack_hook.execute()
```

### 상세 메시지 (Blocks)

```python
def detailed_alert(context):
    """상세한 메시지 (Blocks 사용)"""
    ti = context.get('task_instance')

    blocks = [
        {
            "type": "header",
            "text": {"type": "plain_text", "text": "❌ Task Failed"}
        },
        {
            "type": "section",
            "fields": [
                {"type": "mrkdwn", "text": f"*DAG:* {ti.dag_id}"},
                {"type": "mrkdwn", "text": f"*Task:* {ti.task_id}"},
            ]
        },
        {
            "type": "actions",
            "elements": [
                {
                    "type": "button",
                    "text": {"type": "plain_text", "text": "View Logs"},
                    "url": ti.log_url,
                    "style": "danger"
                }
            ]
        }
    ]

    slack_hook = SlackWebhookHook(
        http_conn_id='slack_conn',
        blocks=blocks,
    )
    slack_hook.execute()
```

---

## 체크리스트

설정 완료 후 확인:

- [ ] Slack Webhook URL 생성 완료
- [ ] Airflow Connection (`slack_conn`) 추가 완료
- [ ] Slack provider 설치 완료
- [ ] 테스트 DAG 실행하여 알림 수신 확인
- [ ] 실제 DAG에 `on_failure_callback` 추가 완료
- [ ] 팀원들에게 Slack 채널 공유

---

## 다음 단계

1. **Email 알림 추가** (백업용)
   - SMTP 설정
   - `email_on_failure: True`

2. **Discord/Telegram 알림 추가** (선택)
   - [AIRFLOW_ALERTS.md](./AIRFLOW_ALERTS.md) 참고

3. **모니터링 대시보드**
   - Airflow UI에서 실패 추적
   - Slack 채널에서 패턴 분석

4. **알림 최적화**
   - 알림 빈도 제한
   - 중요도별 채널 분리
   - 담당자 멘션 자동화

---

## 참고 자료

- [Slack Incoming Webhooks](https://api.slack.com/messaging/webhooks)
- [Airflow Slack Provider](https://airflow.apache.org/docs/apache-airflow-providers-slack/)
- [Slack Block Kit Builder](https://app.slack.com/block-kit-builder) - 메시지 디자인

끝! 이제 실패 시 즉시 Slack으로 알림을 받을 수 있습니다. 🎉
