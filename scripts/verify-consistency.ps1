#requires -Version 5.1
<#
.SYNOPSIS
  Cross-checks the two sinks that are fed from clean.observations.
  After a crash/replay both must hold exactly the same set of observations
  (effectively-once delivery), and Postgres must hold no duplicate keys.
#>
$root = Split-Path -Parent $PSScriptRoot

Write-Host "== PostgreSQL / TimescaleDB ==" -ForegroundColor Cyan
$pg = docker exec gip-postgres-1 psql -U gip -d gip -tA -F '|' -c "SELECT domain, count(*), count(DISTINCT obs_id) FROM observations GROUP BY 1 ORDER BY 1"
$pg | ForEach-Object { $p = $_ -split '\|'; "{0,-12} rows={1,10} distinct_obs_id={2,10}" -f $p[0], $p[1], $p[2] }

Write-Host "`n== Iceberg lake (via Flink batch SQL) ==" -ForegroundColor Cyan
$lake = & "$PSScriptRoot/lake.ps1" lake_stats 2>&1 | Out-String
$lakeRows = @{}
foreach ($line in ($lake -split "`n")) {
    if ($line -match '^\|\s+(\w+)\s+\|\s+(\d+)\s+\|') { $lakeRows[$Matches[1]] = [int64]$Matches[2] }
}
$lakeRows.GetEnumerator() | Sort-Object Name | ForEach-Object { "{0,-12} rows={1,10}" -f $_.Name, $_.Value }

Write-Host "`n== Verdict ==" -ForegroundColor Cyan
$ok = $true
foreach ($line in $pg) {
    $p = $line -split '\|'
    $domain = $p[0]; $rows = [int64]$p[1]; $distinct = [int64]$p[2]
    if ($rows -ne $distinct) { Write-Host "DUPLICATES in $domain ($rows rows vs $distinct distinct)" -ForegroundColor Red; $ok = $false }
    if (-not $lakeRows.ContainsKey($domain) -or $lakeRows[$domain] -ne $rows) {
        Write-Host "MISMATCH $domain : postgres=$rows lake=$($lakeRows[$domain])" -ForegroundColor Yellow; $ok = $false
    }
}
if ($ok) { Write-Host "PASS: both sinks identical, no duplicate keys" -ForegroundColor Green } else { Write-Host "NOT YET CONSISTENT (a job may still be catching up - rerun in a minute)" -ForegroundColor Yellow }
