#!/usr/bin/env bash
# Submits the SQL pipelines to the session cluster. Idempotent: a job that is already running
# (matched by name) is not submitted twice.
set -euo pipefail

export STARTUP_MODE="${STARTUP_MODE:-group-offsets}"
export POSTGRES_PASSWORD="${POSTGRES_PASSWORD:?POSTGRES_PASSWORD is required}"
export S3_ACCESS_KEY="${S3_ACCESS_KEY:-gipaccess}"
export S3_SECRET_KEY="${S3_SECRET_KEY:-gipsecret}"
export GROUP_SUFFIX="${GROUP_SUFFIX:-}"
export WATERMARK_DELAY_HOURS="${WATERMARK_DELAY_HOURS:-2}"

# Literal on purpose: envsubst receives this list of variable names, the shell must not expand it.
# shellcheck disable=SC2016
VARS='${STARTUP_MODE} ${POSTGRES_PASSWORD} ${S3_ACCESS_KEY} ${S3_SECRET_KEY} ${GROUP_SUFFIX} ${WATERMARK_DELAY_HOURS}'
FLINK=/opt/flink/bin

submit() {
  local name="$1" file="$2"
  if "$FLINK/flink" list -r 2>/dev/null | grep -q "$name"; then
    echo ">> $name is already running - skipping"
    return
  fi
  echo ">> submitting $name"
  envsubst "$VARS" < "$file" > "/tmp/$name.sql"
  "$FLINK/sql-client.sh" -f "/tmp/$name.sql"
}

submit gip-normalize /opt/flink/sql/10_normalize.sql
submit gip-serve     /opt/flink/sql/20_serve.sql
submit gip-lake      /opt/flink/sql/30_lake.sql
submit gip-alerts    /opt/flink/sql/40_alerts.sql

echo ">> running jobs:"
"$FLINK/flink" list -r
