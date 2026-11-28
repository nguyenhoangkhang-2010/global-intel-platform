#requires -Version 5.1
<#
.SYNOPSIS
  Fault-tolerance experiment: SIGKILL the Flink TaskManager while data is flowing, then measure
  how long the pipeline takes to recover.

.DESCRIPTION
  1. `docker kill` the TaskManager (hard crash, no graceful shutdown, in-flight state is lost).
  2. After -RestartDelaySeconds this script plays the role of the orchestrator (Kubernetes/YARN
     would reschedule the pod) and starts the container again. `docker kill` does not trigger
     Docker's own restart policy, so without this step nothing would bring the TaskManager back.
  3. Flink restores every job from its last S3 checkpoint and resumes from the Kafka offsets that
     were committed with that checkpoint.
  4. Polls the REST API until all gip-* jobs are RUNNING again and reports recovery time.
  Verify data integrity afterwards with ./scripts/verify-consistency.ps1
#>
param(
    [string]$Flink = "http://localhost:8081",
    [int]$RestartDelaySeconds = 5,
    [int]$TimeoutSeconds = 240
)

function Get-GipJobs {
    try { (Invoke-RestMethod "$Flink/jobs/overview" -TimeoutSec 3).jobs | Where-Object { $_.name -like 'gip-*' } } catch { @() }
}
function Test-AllRunning($jobs) { $jobs.Count -ge 3 -and -not ($jobs | Where-Object state -ne 'RUNNING') }

$before = Get-GipJobs
Write-Host "jobs before : $(($before | ForEach-Object { "$($_.name)=$($_.state)" }) -join ', ')"
if (-not (Test-AllRunning $before)) { Write-Warning "not all jobs are RUNNING; the measurement would be meaningless"; return }

$t0 = Get-Date
docker kill gip-flink-taskmanager-1 | Out-Null
Write-Host "[+0.0s] TaskManager killed (SIGKILL)"

Start-Sleep -Seconds $RestartDelaySeconds
docker start gip-flink-taskmanager-1 | Out-Null
Write-Host ("[+{0:N1}s] container restarted by 'orchestrator'" -f ((Get-Date) - $t0).TotalSeconds)

$sawDown = $false
while (((Get-Date) - $t0).TotalSeconds -lt $TimeoutSeconds) {
    Start-Sleep -Seconds 1
    $jobs = Get-GipJobs
    if (-not (Test-AllRunning $jobs)) { $sawDown = $true; continue }
    if ($sawDown) { break }
}
$recovery = [math]::Round(((Get-Date) - $t0).TotalSeconds, 1)

if (Test-AllRunning (Get-GipJobs)) {
    Write-Host "[+${recovery}s] all gip-* jobs RUNNING again" -ForegroundColor Green
    Write-Host "RECOVERY_SECONDS=$recovery (includes the ${RestartDelaySeconds}s orchestrator delay)"
} else {
    Write-Host "TIMEOUT after ${TimeoutSeconds}s - jobs did not recover" -ForegroundColor Red
}
foreach ($j in Get-GipJobs) {
    $c = try { (Invoke-RestMethod "$Flink/jobs/$($j.jid)/checkpoints").counts } catch { $null }
    "{0,-14} {1,-9} checkpoints completed={2} failed={3} restored={4}" -f $j.name, $j.state, $c.completed, $c.failed, $c.restored
}
