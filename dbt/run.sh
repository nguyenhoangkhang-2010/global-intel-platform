#!/bin/sh
# `dbt run`, reported to the lineage server when there is one (docker-compose.lineage.yml sets
# OPENLINEAGE_URL). Used by the dbt-refresh loop and by the Airflow DAG dbt_refresh.
#
# Lineage must never hold up the marts. Left alone, dbt-ol retries each of its 30 events for more than
# half a minute when the server is away, so: ask first, and if it goes away mid-run, give up at once.
if [ -n "${OPENLINEAGE_URL:-}" ]; then
  if python -c 'import sys, urllib.request as u; u.urlopen(sys.argv[1] + "/api/v1/namespaces", timeout=3)' \
      "$OPENLINEAGE_URL" 2>/dev/null; then
    export OPENLINEAGE__TRANSPORT__TYPE=http
    export OPENLINEAGE__TRANSPORT__URL="$OPENLINEAGE_URL"
    export OPENLINEAGE__TRANSPORT__TIMEOUT=2
    export OPENLINEAGE__TRANSPORT__RETRY='{"total": 0}'
    unset OPENLINEAGE_URL
    exec dbt-ol run "$@"
  fi
  echo "lineage server $OPENLINEAGE_URL is unreachable: running dbt without it"
fi
exec dbt run "$@"
