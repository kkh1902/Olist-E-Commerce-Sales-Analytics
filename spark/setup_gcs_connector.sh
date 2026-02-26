#!/bin/bash
#
# GCS Connector Setup Script
# ===========================
#
# Bitnami Spark 이미지에 GCS connector JAR 파일을 다운로드합니다.
# 이 스크립트는 선택사항이며, DockerOperator에서 자동으로 다운로드합니다.
#
# 로컬에서 Spark를 테스트하고 싶다면 이 스크립트를 실행하세요.

set -e

echo "=================================="
echo "GCS Connector Setup for Spark"
echo "=================================="

CONNECTOR_URL="https://storage.googleapis.com/hadoop-lib/gcs/gcs-connector-hadoop3-latest.jar"
TARGET_DIR="./jars"
TARGET_FILE="$TARGET_DIR/gcs-connector-hadoop3-latest.jar"

# 디렉터리 생성
mkdir -p "$TARGET_DIR"

# 다운로드
echo "Downloading GCS connector..."
wget -q -O "$TARGET_FILE" "$CONNECTOR_URL"

echo "✅ GCS connector downloaded to: $TARGET_FILE"
echo ""
echo "Usage:"
echo "  docker run -v $(pwd)/jars:/opt/bitnami/spark/jars bitnami/spark:3.5 spark-submit ..."
echo ""
