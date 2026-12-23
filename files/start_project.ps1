# Starts the whole project after Docker or the laptop was closed, then checks it.
#   powershell -ExecutionPolicy Bypass -File .\start_project.ps1
#
# It starts the containers that already exist. Do not use "docker compose up" for this:
# the compose file names other HDFS volumes, so HDFS would come back empty.
# Safe to run again at any time. It never removes containers, volumes or data.

$ErrorActionPreference = 'Continue'
Set-Location $PSScriptRoot

function Title([string]$Text) { Write-Host ''; Write-Host "=== $Text  [$(Get-Date -Format 'HH:mm:ss')]" -ForegroundColor Cyan }
function Stop-Here([string]$Text) {
    Write-Host ''
    Write-Host "STOPPED: $Text" -ForegroundColor Red
    Write-Host 'Nothing was deleted. You can run this script again.' -ForegroundColor Yellow
    exit 1
}
# Repeats a test until it is true. Returns $false if the time runs out.
function Wait-Until([string]$What, [int]$Minutes, [scriptblock]$Test) {
    Write-Host "Waiting for $What..."
    $end = (Get-Date).AddMinutes($Minutes)
    while ((Get-Date) -lt $end) {
        if (& $Test) { Write-Host "$What is ready" -ForegroundColor Green; return $true }
        Start-Sleep 5
    }
    return $false
}
function Start-Containers([string[]]$Names) {
    foreach ($n in $Names) {
        docker start $n | Out-Null
        if ($LASTEXITCODE -ne 0) { Stop-Here "The container $n did not start." }
        Write-Host "  started $n"
    }
}
function Test-Docker { docker info 2>$null | Out-Null; return ($LASTEXITCODE -eq 0) }
function Test-Airflow {
    try {
        $h = Invoke-RestMethod 'http://localhost:8085/health' -TimeoutSec 10
        return ($h.metadatabase.status -eq 'healthy' -and $h.scheduler.status -eq 'healthy')
    } catch { return $false }
}

Title 'STEP 1 of 5: Docker'
if (-not (Test-Docker)) {
    $exe = Join-Path $env:ProgramFiles 'Docker\Docker\Docker Desktop.exe'
    if (-not (Test-Path $exe)) { Stop-Here 'Docker Desktop was not found. Open it yourself, then run this again.' }
    Start-Process $exe
}
if (-not (Wait-Until 'Docker' 10 { Test-Docker })) { Stop-Here 'Docker did not start in 10 minutes.' }

Title 'STEP 2 of 5: Kafka, HDFS and InfluxDB'
Start-Containers 'kafka', 'namenode', 'datanode', 'influxdb'
if (-not (Wait-Until 'Kafka' 5 {
    docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list 2>$null | Out-Null
    $LASTEXITCODE -eq 0
})) { Stop-Here 'Kafka did not answer.' }
if (-not (Wait-Until 'HDFS' 10 {
    "$(docker exec namenode hdfs dfsadmin -safemode get 2>$null)" -match 'Safe mode is OFF'
})) { Stop-Here 'HDFS did not leave safe mode.' }
if (-not (Wait-Until 'InfluxDB' 5 {
    docker exec influxdb influx ping 2>$null | Out-Null
    $LASTEXITCODE -eq 0
})) { Stop-Here 'InfluxDB did not answer.' }

Title 'STEP 3 of 5: everything that uses them'
Start-Containers 'producer-bybit', 'producer-kraken', 'flume-agent2', 'flink-jobmanager', 'flink-taskmanager',
                 'flink-influx-writer', 'grafana', 'kafka-ui', 'spark-master', 'bigdatap-airflow-db', 'bigdatap-airflow'
if (-not (Wait-Until 'Flink' 5 {
    try { (Invoke-RestMethod 'http://localhost:8082/overview' -TimeoutSec 10).'slots-total' -gt 0 } catch { $false }
})) { Stop-Here 'Flink did not become ready.' }

Title 'STEP 4 of 5: Flink jobs and Airflow'
# Flink forgets its jobs when it restarts. This step submits only the ones that are missing.
powershell -NoProfile -ExecutionPolicy Bypass -File .\finish_project.ps1 -Step flink
if ($LASTEXITCODE -ne 0) { Stop-Here 'The Flink jobs did not start. See logs\finish_log.txt' }

$airflow = Wait-Until 'Airflow' 10 { Test-Airflow }
if (-not $airflow) {
    # an old pid file can stop the web page from starting again
    Write-Host 'Airflow is slow. Restarting it once...' -ForegroundColor Yellow
    docker exec bigdatap-airflow rm -f /opt/airflow/airflow-webserver.pid
    docker restart bigdatap-airflow | Out-Null
    $airflow = Wait-Until 'Airflow' 10 { Test-Airflow }
}

Title 'STEP 5 of 5: check everything'
powershell -NoProfile -ExecutionPolicy Bypass -File .\finish_project.ps1 -Step verify
if ($airflow) { Write-Host '  [ OK ]     Airflow - http://localhost:8085' -ForegroundColor Green }
else { Write-Host '  [PROBLEM]  Airflow - not ready. Look at: docker logs --tail 50 bigdatap-airflow' -ForegroundColor Red }
Write-Host ''
Write-Host 'Read the lines above: every one should say OK. Keep the laptop awake and plugged in.' -ForegroundColor Yellow
