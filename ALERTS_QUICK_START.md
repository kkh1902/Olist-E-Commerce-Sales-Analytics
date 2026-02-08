# 🚨 Airflow 에러 알림 빠른 시작 (5분)

## TL;DR

```bash
# 1. Slack Webhook 생성 (2분)
# https://api.slack.com/messaging/webhooks

# 2. Airflow Connection 추가 (1분)
airflow connections add 'slack_conn' \
    --conn-type 'http' \
    --conn-host 'https://hooks.slack.com/services' \
    --conn-password 'YOUR_WEBHOOK_PATH'

# 3. Slack Provider 설치 (1분)
pip install apache-airflow-providers-slack

# 4. 테스트 (1분)
airflow dags trigger test_slack_notification
```

**끝! 이제 DAG 실패 시 Slack으로 알림이 옵니다.** ✅

---

## 상세 설정 (5분)

### 1️⃣ Slack Webhook URL 생성 (2분)

1. Slack 워크스페이스 로그인
2. Apps → "Incoming Webhooks" 검색
3. "Add to Slack"
4. 채널 선택 (예: `#data-alerts`)
5. Webhook URL 복사:
   ```
   https://hooks.slack.com/services/T00000000/B00000000/XXXXXXXXXXXX
   ```

### 2️⃣ Airflow Connection 설정 (1분)

**방법 A: UI (추천)**

1. Airflow UI → Admin → Connections
2. "+" 클릭
3. 입력:
   - Connection Id: `slack_conn`
   - Connection Type: `HTTP`
   - Host: `https://hooks.slack.com/services`
   - Password: `T00000000/B00000000/XXXXXXXXXXXX` (Webhook URL의 뒷부분)
4. Save

**방법 B: CLI**

```bash
docker exec -it airflow-webserver-1 bash

airflow connections add 'slack_conn' \
    --conn-type 'http' \
    --conn-host 'https://hooks.slack.com/services' \
    --conn-password 'T00000000/B00000000/XXXXXXXXXXXX'
```

### 3️⃣ Slack Provider 설치 (1분)

```bash
# 컨테이너 접속
docker exec -it airflow-webserver-1 bash

# 설치
pip install apache-airflow-providers-slack

# 확인
pip show apache-airflow-providers-slack
```

또는 `.env` 파일에 추가:

```bash
_PIP_ADDITIONAL_REQUIREMENTS=apache-airflow-providers-google>=10.0.0 apache-airflow-providers-slack>=8.0.0 pandas
```

그리고 재시작:

```bash
docker-compose down
docker-compose up -d
```

### 4️⃣ 테스트 (1분)

```bash
# 테스트 DAG 트리거
airflow dags trigger test_slack_notification

# 또는 Airflow UI에서
# DAGs → test_slack_notification → Trigger DAG
```

**Slack 채널에서 알림 확인!** 🎉

---

## ✅ 설정 완료

이제 모든 DAG가 실패하면 자동으로 Slack 알림을 보냅니다.

알림에 포함되는 정보:
- ❌ DAG 이름
- 📝 실패한 Task 이름
- 📅 실행 일시
- 🔢 재시도 횟수
- ⚠️ 에러 메시지
- 🔗 로그 링크 (클릭 가능)

---

## 🎨 알림 예시

```
❌ Airflow Task Failed

DAG: csv_to_parquet_multi_dataset
Task: transform_orders
실행 일시: 2024-01-01 00:00:00
시도: 2/2

에러:
Connection timeout to GCS bucket

[로그 보기] (버튼)
```

---

## 🔧 커스터마이징

### 재시도 중에는 알림 안 받기 (추천)

현재 설정 (`smart_alert_failure`):
- ✅ 첫 번째 시도 실패 → 알림 안 보냄
- ✅ 두 번째 시도 실패 → 알림 보냄

### 즉시 알림 받기

`airflow/dags/csv_to_parquet.py` 수정:

```python
from common.notifications import slack_alert_failure  # smart 제거

default_args = {
    'on_failure_callback': slack_alert_failure,  # 즉시 알림
    ...
}
```

### 성공 알림도 받기

```python
from common.notifications import slack_alert_failure, slack_alert_success

default_args = {
    'on_failure_callback': slack_alert_failure,
    'on_success_callback': slack_alert_success,  # 성공도 알림
    ...
}
```

### 특정 DAG만 알림

```python
# critical한 DAG만 알림 받기
if 'production' in dag_id or 'critical' in dag_id:
    default_args['on_failure_callback'] = slack_alert_failure
```

---

## 🐛 트러블슈팅

### "Connection 'slack_conn' not found"

```bash
# Connection 확인
airflow connections list | grep slack

# 추가
airflow connections add 'slack_conn' --conn-type 'http' ...
```

### "No module named 'airflow.providers.slack'"

```bash
pip install apache-airflow-providers-slack
```

### 알림이 안 옴

체크리스트:
- [ ] Slack Webhook URL이 유효한가?
- [ ] Airflow Connection이 올바른가?
- [ ] Slack provider가 설치되었나?
- [ ] 태스크가 실제로 실패했나?
- [ ] `on_failure_callback`이 설정되었나?

---

## 📚 더 알아보기

- **[전체 알림 가이드](./docs/AIRFLOW_ALERTS.md)** - Discord, Telegram, Email 등
- **[Slack 설정 상세](./docs/SLACK_SETUP.md)** - 고급 설정 및 커스터마이징
- **[DAG 개발 프로세스](./docs/DAG_DEVELOPMENT_PROCESS.md)** - TDD 개발 방법

---

## 📝 요약

```bash
# 5분 만에 완료
1. Slack Webhook 생성           (2분)
2. Airflow Connection 추가      (1분)
3. Slack Provider 설치          (1분)
4. 테스트                        (1분)

# 이제 모든 DAG 실패 시 Slack 알림!
```

**Happy Monitoring! 🚀**
