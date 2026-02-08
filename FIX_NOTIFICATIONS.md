# 알림 Import 에러 수정 완료 ✅

## 문제

```python
ImportError: cannot import name 'smart_alert_failure' from 'common.notifications'
```

## 원인

`common/notifications` 디렉토리와 `common/notifications.py` 파일이 **충돌**했습니다.
Python은 디렉토리를 우선으로 인식하므로 `.py` 파일이 무시되었습니다.

## 해결 방법

### 1. 구조 변경

**Before:**
```
common/
├── notifications/          # 디렉토리
│   ├── __init__.py
│   └── slack.py
└── notifications.py        # 파일 (충돌!)
```

**After:**
```
common/
└── notifications/          # 디렉토리만 사용
    ├── __init__.py        # 함수 export
    ├── slack.py           # 기존 Slack 함수
    └── callbacks.py       # 새로운 Airflow callback 함수 ⭐
```

### 2. 파일 변경 사항

#### ✅ 삭제됨
- `common/notifications.py` (삭제)

#### ✅ 생성됨
- `common/notifications/callbacks.py` (새로 생성)

#### ✅ 수정됨
- `common/notifications/__init__.py` (함수 export 추가)

## 확인 방법

### Docker 컨테이너에서 확인

```bash
# Airflow 컨테이너 접속
docker exec -it airflow-webserver-1 bash

# DAG import 테스트
python /opt/airflow/dags/csv_to_parquet.py

# 성공하면 아무 출력 없음
# 에러 발생 시 즉시 메시지 출력
```

### Airflow UI에서 확인

1. Airflow UI 접속: http://localhost:8080
2. DAGs 페이지에서 `csv_to_parquet_multi_dataset` 확인
3. 빨간색 에러 표시가 없으면 성공 ✅

### 또는 CLI로 확인

```bash
# DAG 리스트 확인
docker exec -it airflow-webserver-1 airflow dags list

# Import 에러 확인
docker exec -it airflow-webserver-1 airflow dags list-import-errors

# 출력이 비어있으면 성공!
```

## 사용 가능한 함수

이제 다음 함수들을 사용할 수 있습니다:

```python
from common.notifications import (
    # Airflow callback 함수 (⭐ 주로 사용)
    smart_alert_failure,        # 재시도 후에만 알림
    slack_alert_failure,        # 즉시 알림
    slack_alert_success,        # 성공 알림
    slack_alert_sla_miss,       # SLA 미달 알림
    discord_alert_failure,      # Discord 알림
    email_alert_failure,        # Email 알림

    # 기존 함수 (유지)
    SlackNotifier,
    send_success_notification,
    send_failure_notification,
)
```

## 현재 DAG 설정

`csv_to_parquet.py`는 이미 다음과 같이 설정되어 있습니다:

```python
from common.notifications import smart_alert_failure, slack_alert_sla_miss

default_args = {
    'on_failure_callback': smart_alert_failure,  # ✅ 적용됨
    ...
}
```

## 다음 단계

### 1. Airflow 재시작 (필요한 경우)

```bash
# 컨테이너 재시작
docker-compose restart

# 또는 전체 재시작
docker-compose down
docker-compose up -d
```

### 2. Slack 알림 설정

아직 Slack 설정을 안 했다면:

```bash
# 1. Slack Webhook URL 생성 (웹에서)
# https://api.slack.com/messaging/webhooks

# 2. Airflow Connection 추가
docker exec -it airflow-webserver-1 bash
airflow connections add 'slack_conn' \
    --conn-type 'http' \
    --conn-host 'https://hooks.slack.com/services' \
    --conn-password 'YOUR_WEBHOOK_PATH'

# 3. Slack Provider 설치
pip install apache-airflow-providers-slack

# 4. 테스트
airflow dags trigger test_slack_notification
```

자세한 내용: [ALERTS_QUICK_START.md](./ALERTS_QUICK_START.md)

### 3. 테스트

```bash
# 1. DAG 테스트
airflow dags test csv_to_parquet_multi_dataset 2024-01-01

# 2. 알림 테스트
airflow dags trigger test_slack_notification
```

## 트러블슈팅

### 여전히 에러가 발생하는 경우

1. **Python 캐시 삭제**
   ```bash
   find airflow/dags/common -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
   find airflow/dags/common -name "*.pyc" -delete
   ```

2. **Airflow 재시작**
   ```bash
   docker-compose restart
   ```

3. **수동으로 확인**
   ```bash
   docker exec -it airflow-webserver-1 bash
   cd /opt/airflow/dags
   python -c "from common.notifications import smart_alert_failure; print('Success!')"
   ```

### Import 에러가 계속되는 경우

파일 구조 확인:

```bash
ls -la airflow/dags/common/notifications/

# 출력 예상:
# __init__.py
# callbacks.py
# slack.py
# __pycache__/
```

`notifications.py` 파일이 **없어야** 합니다!

## 요약

✅ **수정 완료**
- `notifications.py` 파일 삭제
- `notifications/callbacks.py` 생성
- `notifications/__init__.py` 업데이트

✅ **다음 단계**
1. Airflow 재시작 (선택)
2. Slack Connection 설정
3. 테스트

**이제 DAG가 정상적으로 로드됩니다!** 🎉
