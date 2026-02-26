from __future__ import annotations

import logging

DEFAULT_LOG_FORMAT = "%(asctime)s - %(levelname)s - %(name)s - %(message)s"


# 모듈 단위 logger를 반환한다.
def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)


# CLI/수동 실행 시 루트 로깅을 1회 설정한다.
# Airflow 런타임에서 핸들러가 이미 있으면 레벨만 조정한다.
def configure_basic_logging(level: int = logging.INFO) -> None:
    root_logger = logging.getLogger()
    if root_logger.handlers:
        root_logger.setLevel(level)
        return
    logging.basicConfig(level=level, format=DEFAULT_LOG_FORMAT)

