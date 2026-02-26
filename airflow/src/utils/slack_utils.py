from __future__ import annotations

import json
import urllib.error
import urllib.request

from src.utils.logging_utils import get_logger

logger = get_logger(__name__)


def send_slack_webhook(
    webhook_url: str,
    text: str,
    *,
    username: str = "airflow-bot",
    timeout: int = 10,
) -> bool:
    # Webhook URL이 비어 있으면 알림을 보내지 않는다.
    # 개발 환경에서 Slack 연동을 아직 하지 않았을 때도 파이프라인 자체는 동작해야 하므로
    # 예외를 발생시키지 않고 조용히 skip 처리한다.
    if not webhook_url.strip():
        logger.info("Slack webhook URL is empty, skipping notification.")
        return False

    # Slack Incoming Webhook 형식에 맞는 최소 payload를 구성한다.
    # text만으로도 알림은 충분히 전달되며, 필요하면 추후 blocks 확장 가능하다.
    payload = {
        "text": text,
        "username": username,
    }
    # 표준 라이브러리 urllib를 사용해 의존성 추가 없이 전송한다.
    request = urllib.request.Request(
        webhook_url,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    try:
        # HTTP 2xx면 성공으로 간주한다.
        with urllib.request.urlopen(request, timeout=timeout) as response:
            status_code = getattr(response, "status", 200)
            if 200 <= status_code < 300:
                return True
            # 응답은 왔지만 실패 코드인 경우 False를 반환하고 로깅한다.
            logger.error("Slack webhook returned non-2xx status: %s", status_code)
            return False
    except urllib.error.URLError as exc:
        # 네트워크/URL 오류는 Airflow 본 작업을 막지 않기 위해 로그만 남기고 False 처리한다.
        logger.error("Failed to send Slack webhook: %s", exc)
        return False
