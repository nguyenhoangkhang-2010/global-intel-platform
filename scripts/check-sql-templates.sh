#!/usr/bin/env bash
# Fails if a Flink SQL file uses a ${VAR} placeholder that nothing substitutes.
#
# The SQL files are templates: flink/submit.sh runs `envsubst` with an explicit variable list, and
# scripts/lake.ps1 does the same with two S3 variables. envsubst leaves unknown ${VAR} untouched,
# so a typo or a forgotten variable ships a literal "${...}" into a connector option and fails at
# runtime, deep inside a container. This turns that into a CI failure.

# The ${NAME} patterns in this file are literal text for envsubst, not shell expansions.
# shellcheck disable=SC2016
set -euo pipefail

cd "$(dirname "$0")/.."
status=0

# Variables submit.sh substitutes (the VARS='...' line).
submit_vars=$(grep -E "^VARS='" flink/submit.sh | grep -oE '\$\{[A-Z_]+\}' | sort -u)
# Variables scripts/lake.ps1 substitutes for ad-hoc queries.
adhoc_vars=$(printf '%s\n' '${S3_ACCESS_KEY}' '${S3_SECRET_KEY}' | sort -u)

check() {
  local label="$1" allowed="$2"; shift 2
  local used
  used=$(grep -ohE '\$\{[A-Z_]+\}' "$@" 2>/dev/null | sort -u || true)
  local missing
  missing=$(comm -23 <(printf '%s\n' "$used") <(printf '%s\n' "$allowed") | sed '/^$/d')
  if [ -n "$missing" ]; then
    echo "FAIL [$label]: placeholders with no substitution:"
    awk '{ print "  " $0 }' <<< "$missing"
    status=1
  else
    echo "ok   [$label]: $(printf '%s\n' "$used" | sed '/^$/d' | wc -l | tr -d ' ') placeholder(s), all substituted"
  fi
}

check "flink/sql jobs"  "$submit_vars" flink/sql/10_normalize.sql flink/sql/20_serve.sql flink/sql/30_lake.sql flink/sql/40_alerts.sql
check "flink/sql adhoc" "$adhoc_vars"  flink/sql/adhoc/*.sql
# scripts/bench_scaleout.py fills these three (and only these) with envsubst.
bench_vars=$(printf '%s\n' '${PARALLELISM}' '${BENCH_TOPIC}' '${CHECKPOINT_INTERVAL}' | sort -u)
check "flink/sql bench" "$bench_vars"  flink/sql/bench/*.sql

# scripts/test-alert-rules.ps1 extracts the rules between these markers; without them the test
# would silently run on nothing.
for marker in 'BEGIN RULES' 'END RULES'; do
  if ! grep -q "$marker" flink/sql/40_alerts.sql; then
    echo "FAIL [40_alerts.sql]: marker '$marker' is missing (the rule test depends on it)"
    status=1
  fi
done

# Every variable submit.sh exports must actually be exported before envsubst runs.
for v in $(printf '%s\n' "$submit_vars" | tr -d '${}'); do
  if ! grep -qE "^export $v=" flink/submit.sh; then
    echo "FAIL [submit.sh]: $v is in VARS but never exported"
    status=1
  fi
done

exit $status
