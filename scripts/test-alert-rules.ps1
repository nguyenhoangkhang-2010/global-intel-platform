#requires -Version 5.1
<#
.SYNOPSIS
  Tests the alert rules in flink/sql/40_alerts.sql on hand-made data, using Flink itself in batch mode.

.DESCRIPTION
  Extracts the BEGIN RULES..END RULES block of the production SQL, puts a fixture in front of it
  and an assertion after it, and runs the result on the Flink cluster. The fixture sits on every
  threshold boundary (1.49 vs 1.5, 200 vs 201, ...), so a changed threshold fails here.
  Needs the stack running (docker compose up -d). Exit code 0 = pass.
#>
$root = Split-Path -Parent $PSScriptRoot

$cmd = @'
set -e
cd /opt/flink/sql
sed -n '/BEGIN RULES/,/END RULES/p' 40_alerts.sql > /tmp/rules.sql
test -s /tmp/rules.sql || { echo 'NO RULES BLOCK FOUND'; exit 3; }
cat adhoc/alert_rules_test_head.sql /tmp/rules.sql adhoc/alert_rules_test_tail.sql > /tmp/test.sql
/opt/flink/bin/sql-client.sh -f /tmp/test.sql
'@

Push-Location $root
try {
    $out = docker compose run --rm --no-deps -v "${root}/flink/sql:/opt/flink/sql:ro" --entrypoint bash flink-submit -c $cmd 2>&1 | Out-String
} finally { Pop-Location }

$out = $out -replace '\x1b\[[0-9;]*m', ''   # sql-client colours its [ERROR] lines
$problems = @($out -split "`n" | Where-Object { $_ -match '^\|\s+(MISSING|UNEXPECTED)' })
$checked = if ($out -match '\|\s+alert ids checked\s+\|\s+(\d+)\s+\|') { [int]$Matches[1] } else { 0 }
# Only the client's own error marker counts: the word "Exception" also appears in harmless log text.
$failed = $out -match '(?m)^\s*\[ERROR\]|NO RULES BLOCK'

if ($problems.Count -gt 0) {
    Write-Host "FAIL: the rules disagree with the specification" -ForegroundColor Red
    $problems | ForEach-Object { Write-Host "  $_" }
    exit 1
}
if ($failed -or $checked -eq 0) {
    Write-Host "ERROR: the test did not run to completion" -ForegroundColor Yellow
    $out -split "`n" | Where-Object { $_ -match 'ERROR|Exception|NO RULES' } | Select-Object -First 8 | ForEach-Object { Write-Host "  $_" }
    exit 2
}
Write-Host "PASS: $checked expected alert ids produced exactly, nothing else fired" -ForegroundColor Green
exit 0
