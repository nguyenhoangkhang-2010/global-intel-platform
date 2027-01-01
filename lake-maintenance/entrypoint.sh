#!/usr/bin/env bash
# Entry point of the lake-maintenance image. One-shot commands and the timed loop share it.
#   report | compact | expire | orphans | run | compare | count | bench | replay | loop | idle | test
set -euo pipefail

SPARK_HOME="${SPARK_HOME:-/opt/spark}"
INTERVAL="${LAKE_MAINTENANCE_SECONDS:-3600}"

# Local mode: the lake is small and the cluster's TaskManager is busy with the streaming jobs.
# spark_run <script> [args]
spark_run() {
  local script="$1"
  shift
  "$SPARK_HOME/bin/spark-submit" \
    --master "local[${LAKE_CORES:-2}]" \
    --driver-memory "${LAKE_DRIVER_MEMORY:-2g}" \
    --conf spark.ui.enabled=false \
    --conf spark.driver.extraJavaOptions="-Duser.timezone=UTC -Duser.home=/tmp" \
    "/app/$script" "$@"
}

cmd="${1:-help}"
[ "$#" -gt 0 ] && shift

case "$cmd" in
  report)
    exec python3 /app/maintain.py report "$@"
    ;;
  compact | expire | orphans | run | compare | count)
    spark_run maintain.py "$cmd" "$@"
    ;;
  bench)
    spark_run bench_read.py "$@"
    ;;
  replay)
    spark_run replay.py "$@"
    ;;
  loop)
    echo "lake maintenance every ${INTERVAL} s"
    while true; do
      spark_run maintain.py run "$@" || echo "run exited with $? - trying again next cycle"
      sleep "$INTERVAL"
    done
    ;;
  idle)
    # Something else (Airflow) schedules the runs and execs them in this container.
    echo "lake maintenance is scheduled externally; waiting"
    exec sleep infinity
    ;;
  test)
    py4j="$(find "$SPARK_HOME/python/lib" -name 'py4j-*-src.zip' | head -n 1)"
    export PYTHONPATH="$SPARK_HOME/python:$py4j"
    cd /app && exec python3 -m pytest -q "$@"
    ;;
  *)
    echo "usage: report | compact | expire | orphans | run [--verify] [--dry-run] | compare --snapshot-id N | bench | replay --topic T ... | loop | test"
    exit 2
    ;;
esac
