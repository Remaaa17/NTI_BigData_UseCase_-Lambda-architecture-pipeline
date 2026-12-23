# Opens the Spark page (http://localhost:4040) with a small job that only reads.
#   powershell -ExecutionPolicy Bypass -File .\spark\open_spark_page.ps1
#   ... -Action stop      close it
# It stays open for 2 hours. It never changes data.
param([string]$Action = 'start')

Set-Location (Split-Path $PSScriptRoot -Parent)
$page = 'http://localhost:4040'
$data = 'hdfs://namenode:9000/crypto/batch/clean_trades'

if ($Action -eq 'stop') {
    docker exec -u root spark-master pkill -f show_ui.py
    Write-Host 'The Spark page is closed.'
    exit 0
}

docker exec spark-master pgrep -f deploy.SparkSubmit | Out-Null
if ($LASTEXITCODE -eq 0) {
    Write-Host "A Spark job is already running. Open $page/jobs/"
    exit 0
}

docker exec -u root spark-master mkdir -p /tmp/bigdatap
docker cp spark/show_ui.py spark-master:/tmp/bigdatap/show_ui.py
if ($LASTEXITCODE -ne 0) {
    Write-Host 'STOPPED: the job could not be copied into the Spark container.'
    exit 1
}
docker exec -d -u root -e PYSPARK_PYTHON=python3 spark-master /spark/bin/spark-submit --master 'local[2]' --driver-memory 900m /tmp/bigdatap/show_ui.py --input $data --minutes 120

Write-Host 'Spark is reading the clean trades. Wait about one minute...'
Start-Sleep 60
Write-Host "Open this page: $page/jobs/"
Write-Host 'If it does not open yet, wait one more minute and try again.'
