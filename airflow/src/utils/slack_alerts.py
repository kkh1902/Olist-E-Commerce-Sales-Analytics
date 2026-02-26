from __future__ import annotations

from src.utils.slack_utils import send_slack_webhook


def send_pipeline_success_alert(
    *,
    webhook_url: str,
    dag_id: str,
    run_id: str,
    dataset: str,
    raw_files: int,
    temp_files: int,
    processed_files: int,
) -> None:
    # 성공 알림은 운영자가 배치 상태를 빠르게 파악하도록 핵심 숫자만 전달한다.
    message = (
        "✅ Airflow 파이프라인 성공\n"
        f"- dag_id: {dag_id}\n"
        f"- run_id: {run_id}\n"
        f"- dataset: {dataset}\n"
        f"- raw_files: {raw_files}\n"
        f"- temp_files: {temp_files}\n"
        f"- processed_files: {processed_files}"
    )
    send_slack_webhook(webhook_url, message, username="airflow-bot")


def send_pipeline_failure_alert(
    *,
    webhook_url: str,
    dag_id: str,
    run_id: str,
    dataset: str,
    failed_tasks: list[str],
    failure_message: str | None,
    reason_object: str | None,
    bucket_name: str | None = None,
) -> None:
    # 실패 알림은 실패 태스크, 에러 메시지, reason.json 경로를 함께 제공해 원인 분석 시간을 줄인다.
    failed_tasks_text = ", ".join(failed_tasks) if failed_tasks else "unknown"
    lines = [
        "❌ Airflow 파이프라인 실패(상세)",
        f"- dag_id: {dag_id}",
        f"- run_id: {run_id}",
        f"- dataset: {dataset}",
        f"- failed_tasks: {failed_tasks_text}",
    ]
    if failure_message:
        lines.append(f"- error: {failure_message}")
    if reason_object:
        if bucket_name:
            lines.append(f"- reason_json: gs://{bucket_name}/{reason_object}")
        else:
            lines.append(f"- reason_json: {reason_object}")
    send_slack_webhook(webhook_url, "\n".join(lines), username="airflow-bot")
