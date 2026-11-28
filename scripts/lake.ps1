#requires -Version 5.1
<#
.SYNOPSIS  Run an ad-hoc Flink SQL batch query from flink/sql/adhoc against the Iceberg lake.
.EXAMPLE   ./scripts/lake.ps1 lake_stats
#>
param([Parameter(Mandatory = $true)][string]$Query)

$root = Split-Path -Parent $PSScriptRoot
$file = "/opt/flink/sql/adhoc/$Query.sql"
$cmd = 'export S3_ACCESS_KEY=${S3_ACCESS_KEY:-gipaccess} S3_SECRET_KEY=${S3_SECRET_KEY:-gipsecret}; ' +
       "envsubst '`${S3_ACCESS_KEY} `${S3_SECRET_KEY}' < $file > /tmp/q.sql && /opt/flink/bin/sql-client.sh -f /tmp/q.sql"
Push-Location $root
try {
    docker compose run --rm --no-deps -v "${root}/flink/sql:/opt/flink/sql:ro" --entrypoint bash flink-submit -c $cmd
} finally { Pop-Location }
