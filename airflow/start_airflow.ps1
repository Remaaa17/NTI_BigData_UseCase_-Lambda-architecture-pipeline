# Airflow for the batch tasks. Separate from finish_project.ps1 and from the main containers.
#   powershell -ExecutionPolicy Bypass -File .\airflow\start_airflow.ps1
#   ... -Action stop      stop Airflow
#   ... -Action restore   start the unused course containers again
# It never removes containers, volumes or data.
param([ValidateSet('start','stop','restore')][string]$Action = 'start')

$ErrorActionPreference = 'Continue'
Set-Location $PSScriptRoot
$LogDir = Join-Path (Split-Path $PSScriptRoot -Parent) 'logs'
New-Item -ItemType Directory -Force -Path $LogDir, 'runs' | Out-Null
$LogFile = Join-Path $LogDir 'airflow_log.txt'
$Url = 'http://localhost:8085'
# Running in the course setup, but not used by this project
$Unused = @('hive-server', 'hive-metastore', 'hive-postgres', 'hbase-regionserver', 'hbase-master', 'flume-test', 'spark-worker')

function Say([string]$Text, [string]$Color = 'Gray') {
    Write-Host $Text -ForegroundColor $Color
    try { Add-Content -Path $LogFile -Value $Text -Encoding UTF8 -ErrorAction Stop } catch { }
}
function Title([string]$Text) { Say ''; Say "=== $Text  [$(Get-Date -Format 'HH:mm:ss')]" 'Cyan' }
function Stop-Here([string]$Text) {
    Say ''; Say "STOPPED: $Text" 'Red'
    Say 'Your main project was not changed. The log is in logs\airflow_log.txt' 'Yellow'
    exit 1
}
function Run([string[]]$DockerArgs) {
    Say "> docker $($DockerArgs -join ' ')" 'DarkGray'
    & docker $DockerArgs 2>&1 | ForEach-Object { Say "$_" }
    $script:Code = $LASTEXITCODE
}
function Get-Out([string[]]$DockerArgs) {
    $out = & docker $DockerArgs 2>$null
    $script:Code = $LASTEXITCODE
    return $out
}
function Retry([string]$What, [string[]]$DockerArgs) {
    for ($i = 1; $i -le 3; $i++) {
        Say "$What, try $i of 3" 'Yellow'
        Run $DockerArgs
        if ($Code -eq 0) { return }
        Start-Sleep 15
    }
    Stop-Here "$What failed three times. Check your internet, then run this script again."
}

Title "AIRFLOW: $Action, $(Get-Date -Format 'yyyy-MM-dd')"
Get-Out @('info') | Out-Null
if ($Code -ne 0) { Stop-Here 'Docker is not running. Open Docker Desktop first.' }

if ($Action -eq 'stop') {
    Run @('compose', '-f', 'docker-compose.airflow.yml', 'stop')
    Say 'Airflow is stopped. Everything else keeps running.' 'Green'; exit 0
}
if ($Action -eq 'restore') {
    foreach ($c in 'hive-postgres', 'hive-metastore', 'hive-server', 'hbase-master', 'hbase-regionserver', 'spark-worker', 'flume-test') {
        if (Get-Out @('inspect', '-f', '{{.State.Status}}', $c)) { Run @('start', $c) }
    }
    exit 0
}

Title 'STEP 1 of 4: stop containers this project does not use'
foreach ($c in $Unused) {
    $state = Get-Out @('inspect', '-f', '{{.State.Status}}', $c)
    if ($state -in 'running', 'restarting') { Run @('stop', $c) }
}
Say 'They are only stopped, not deleted. Bring them back with: -Action restore'

Title 'STEP 2 of 4: images'
$images = @(Get-Out @('images', '--format', '{{.Repository}}:{{.Tag}}'))
$af = @($images | Where-Object { $_ -match '^apache/airflow:(slim-)?2\.(7|8|9|10|11)\.' -and $_ -notmatch 'slim' })
if ($af.Count -gt 0) { $env:AIRFLOW_IMAGE = $af[0]; Say "Using the Airflow image you already have: $($af[0])" 'Green' }
elseif ($images -contains 'bigdata-lab-airflow:local' -and
        "$(Get-Out @('run', '--rm', '--entrypoint', 'airflow', 'bigdata-lab-airflow:local', 'version'))" -match '2\.(7|8|9|10|11)\.') {
    $env:AIRFLOW_IMAGE = 'bigdata-lab-airflow:local'; Say 'Using the Airflow image from your course folder' 'Green'
}
else {
    $env:AIRFLOW_IMAGE = 'apache/airflow:2.10.5-python3.11'
    Retry 'Downloading Airflow (large)' @('pull', $env:AIRFLOW_IMAGE)
}
$pg = @($images | Where-Object { $_ -match '^postgres:(1[2-7])(\D|$)' })
if ($pg.Count -gt 0) { $env:AIRFLOW_DB_IMAGE = $pg[0]; Say "Using the database image you already have: $($pg[0])" 'Green' }
else { $env:AIRFLOW_DB_IMAGE = 'postgres:16-alpine'; Retry 'Downloading the Airflow database' @('pull', 'postgres:16-alpine') }
if ($images -contains 'bigdatap-ml:local') { Say 'The machine learning image is ready' 'Green' }
else { Retry 'Building the machine learning image' @('build', '-t', 'bigdatap-ml:local', 'ml_image') }

Title 'STEP 3 of 4: start Airflow'
$gid = Get-Out @('run', '--rm', '-v', '/var/run/docker.sock:/var/run/docker.sock', 'python:3.12-slim', 'stat', '-c', '%g', '/var/run/docker.sock')
if ("$gid" -match '^\d+$') { $env:DOCKER_SOCK_GID = "$gid" }
Run @('compose', '-f', 'docker-compose.airflow.yml', 'up', '-d')
if ($Code -ne 0) { Stop-Here 'The Airflow containers did not start.' }
$ready = $false
for ($i = 0; $i -lt 90; $i++) {
    Start-Sleep 10
    try {
        $h = Invoke-RestMethod "$Url/health" -TimeoutSec 10
        if ($h.metadatabase.status -eq 'healthy' -and $h.scheduler.status -eq 'healthy') { $ready = $true; break }
    } catch { }
    if ($i % 3 -eq 0) { Say 'Airflow is starting...' }
}
if (-not $ready) { Run @('logs', '--tail', '400', 'bigdatap-airflow'); Stop-Here 'Airflow did not become ready.' }
Run @('exec', 'bigdatap-airflow', 'python', '-c', 'import docker; docker.from_env().ping(); print(1)')
if ($Code -ne 0) { Stop-Here 'Airflow cannot reach Docker, so it could not start the jobs.' }

Title 'STEP 4 of 4: load the workflow'
$found = $false
for ($i = 0; $i -lt 12; $i++) {
    Get-Out @('exec', 'bigdatap-airflow', 'airflow', 'dags', 'unpause', 'crypto_batch') | Out-Null
    if ("$(Get-Out @('exec', 'bigdatap-airflow', 'airflow', 'dags', 'list', '-o', 'plain'))" -match 'crypto_batch') { $found = $true; break }
    Start-Sleep 10
}
Run @('exec', 'bigdatap-airflow', 'airflow', 'dags', 'list-import-errors')
if (-not $found) { Stop-Here 'Airflow did not load the crypto_batch workflow.' }
Run @('exec', 'bigdatap-airflow', 'airflow', 'dags', 'unpause', 'crypto_batch')

# The password is shown here only. It is not written to the log.
$pw = "$(Get-Out @('exec', 'bigdatap-airflow', 'cat', '/opt/airflow/standalone_admin_password.txt'))".Trim()
if (-not $pw) {
    $pw = -join ((48..57) + (97..122) | Get-Random -Count 16 | ForEach-Object { [char]$_ })
    Get-Out @('exec', 'bigdatap-airflow', 'airflow', 'users', 'reset-password', '-u', 'admin', '-p', $pw) | Out-Null
}
Say ''
Say 'AIRFLOW IS READY' 'Green'
Say "Open:      $Url/dags/crypto_batch/graph" 'Green'
Write-Host  "User:      admin" -ForegroundColor Green
Write-Host  "Password:  $pw" -ForegroundColor Green
Say ''
Get-Out @('exec', 'spark-master', 'pgrep', '-f', 'deploy.SparkSubmit') | Out-Null
if ($Code -eq 0) {
    Say 'Another Spark job is running now. Wait for it to finish, then press the play button in Airflow.' 'Yellow'
} elseif ((Read-Host 'Start the first full run now? It can take an hour (y/n)') -eq 'y') {
    Run @('exec', 'bigdatap-airflow', 'airflow', 'dags', 'trigger', 'crypto_batch')
    Say 'Started. Watch it in Airflow. You can close this window, but keep the PC awake.' 'Green'
}
