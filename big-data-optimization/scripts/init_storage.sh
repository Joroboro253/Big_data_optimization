#!/usr/bin/env bash
set -euo pipefail

MINIO_ALIAS=${MINIO_ALIAS:-local}
MINIO_ENDPOINT=${MINIO_ENDPOINT:-http://minio:9000}
MINIO_ACCESS_KEY=${MINIO_ACCESS_KEY:-admin}
MINIO_SECRET_KEY=${MINIO_SECRET_KEY:-admin123}

mc alias set "$MINIO_ALIAS" "$MINIO_ENDPOINT" "$MINIO_ACCESS_KEY" "$MINIO_SECRET_KEY"
mc mb -p "$MINIO_ALIAS/hot" || true
mc mb -p "$MINIO_ALIAS/warm" || true
mc mb -p "$MINIO_ALIAS/cold" || true

echo "MinIO buckets initialized."



