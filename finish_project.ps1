# Runs and checks the Kraken vs Bybit pipeline. Every step is shown here and saved to logs\finish_log.txt
#   powershell -ExecutionPolicy Bypass -File .\finish_project.ps1 -Step verify
#
#   check    start stopped containers
#   flink    start both Flink jobs (Python). Needed after every restart
#   direct   optional: one Flink job that writes straight to InfluxDB. Go back with flink
#   hdfs     copy everything Kafka holds into HDFS
#   spark    clean the trades, train the 21 Spark models
#   bars     export 5-second bars for the price direction models
#   save     save clean trades, results and models in HDFS
#   verify   check every part: OK or PROBLEM
#   status   containers, Flink jobs, HDFS folders and page addresses
#   all      check, hdfs, spark, flink, status
#
# It never removes containers, volumes or collected data.
param([ValidateSet('all','check','hdfs','spark','flink','pyflink','direct','bars','save','verify','status')][string]$Step = 'all')

$ErrorActionPreference = 'Continue'
Set-Location $PSScriptRoot
New-Item -ItemType Directory -Force -Path logs | Out-Null
$LogFile = Join-Path $PSScriptRoot 'logs\finish_log.txt'
$HDFS = 'hdfs://namenode:9000'
$KBIN = '/opt/kafka/bin'
$FlinkUrl = 'http://localhost:8082'
$SpreadJob = 'Kraken vs Bybit Spread and Metrics'
$AlertJob = 'Crypto Alerts'
$DirectJob = 'PyFlink: Direct to InfluxDB'

function Say([string]$Text, [string]$Color = 'Gray') {
    Write-Host $Text -ForegroundColor $Color
    try { Add-Content -Path $LogFile -Value $Text -Encoding UTF8 -ErrorAction Stop } catch { }
}
function Title([string]$Text) { Say ''; Say "=== $Text  [$(Get-Date -Format 'HH:mm:ss')]" 'Cyan' }
function Stop-Here([string]$Text) {
    Say ''; Say "STOPPED: $Text" 'Red'
    Say 'Nothing was deleted. Tell Claude it stopped; the log is in logs\finish_log.txt' 'Yellow'
    exit 1
}
# Runs docker, shows the command and its output live
function Run([string[]]$DockerArgs) {
    Say "> docker $($DockerArgs -join ' ')" 'DarkGray'
    & docker $DockerArgs 2>&1 | ForEach-Object { Say "$_" }
    $script:Code = $LASTEXITCODE
}
# Runs docker quietly and returns its normal output
function Get-Out([string[]]$DockerArgs) {
    $out = & docker $DockerArgs 2>$null
    $script:Code = $LASTEXITCODE
    return $out
}
function Compose([string[]]$More) {
    Run (@('compose') + $More)
}
function Get-Offsets([string]$Topic, [string]$Time) {
    $sum = 0
    foreach ($l in (Get-Out @('exec', 'kafka', "$KBIN/kafka-get-offsets.sh", '--bootstrap-server', 'localhost:9092', '--topic', $Topic, '--time', $Time))) {
        $p = "$l".Split(':'); if ($p.Count -eq 3 -and $p[2] -match '^\d+$') { $sum += [long]$p[2] }
    }
    return $sum
}

function Step-Check {
    Title 'STEP 1 of 4: check the containers'
    Get-Out @('info') | Out-Null
    if ($Code -ne 0) { Stop-Here 'Docker is not running. Open Docker Desktop, wait until it says running, then try again.' }

    $need = @('kafka', 'namenode', 'datanode', 'influxdb', 'grafana', 'flink-jobmanager', 'flink-taskmanager',
              'producer-bybit', 'producer-kraken', 'flume-agent2', 'flink-influx-writer', 'spark-master')
    $missing = @()
    foreach ($c in $need) {
        $state = Get-Out @('inspect', '-f', '{{.State.Status}}', $c)
        if (-not $state) { $missing += $c }
        elseif ($state -ne 'running') {
            Say "$c is $state, starting it"; Run @('start', $c)
        }
    }
    if ($missing.Count -gt 0) {
        Run @('ps', '-a')
        Stop-Here "These containers do not exist: $($missing -join ', '). Run: docker compose up -d --build"
    }
    Say 'Waiting 20 seconds for services to settle...'; Start-Sleep 20
    Run @('ps', '--format', 'table {{.Names}}\t{{.Image}}\t{{.Status}}')
    foreach ($t in 'crypto-trades-bybit', 'crypto-trades-kraken') {
        $n = (Get-Offsets $t 'latest') - (Get-Offsets $t 'earliest')
        Say "Trades stored in Kafka, ${t}: $n" 'Green'
    }
}

function Set-HdfsUser {
    $owner = Get-Out @('exec', 'namenode', 'hdfs', 'dfs', '-stat', '%u', "$HDFS/crypto")
    if ($Code -ne 0 -or -not $owner) {
        Run @('logs', '--tail', '25', 'namenode')
        Stop-Here 'HDFS did not answer, or it has no /crypto folder.'
    }
    $env:HDFS_USER = "$(@($owner)[-1])".Trim()
    Say "HDFS is answering. /crypto belongs to user '$($env:HDFS_USER)'."
}

function Step-Hdfs {
    Title 'STEP 2 of 4: copy all trades from Kafka to HDFS with Flume'
    Set-HdfsUser
    Compose @('--profile', 'backfill', 'up', '-d', '--no-deps', 'flume-backfill')
    if ($Code -ne 0) { Stop-Here 'The Flume backfill container did not start.' }

    $done = $false
    for ($i = 0; $i -lt 120; $i++) {
        Start-Sleep 10
        if ((Get-Out @('inspect', '-f', '{{.State.Status}}', 'flume-backfill')) -ne 'running') { break }
        $lag = 0; $parts = 0; $waiting = $false
        foreach ($l in (Get-Out @('exec', 'kafka', "$KBIN/kafka-consumer-groups.sh", '--bootstrap-server', 'localhost:9092', '--describe', '--group', 'flume-backfill'))) {
            $f = "$l".Trim() -split '\s+'
            if ($f[0] -eq 'flume-backfill' -and $f.Count -ge 6) {
                $parts++
                if ($f[5] -match '^\d+$') { $lag += [long]$f[5] } elseif ($f[4] -ne '0') { $waiting = $true }
            }
        }
        if ($parts -eq 0) { Say 'Flume is connecting...'; continue }
        Say "Trades still to copy: $lag"
        if (-not $waiting -and $lag -lt 1000) { $done = $true; break }
    }
    if (-not $done) {
        Run @('logs', '--tail', '40', 'flume-backfill')
        Stop-Here 'Flume did not finish copying.'
    }
    Say 'Almost everything is copied. Closing the last files...'
    Start-Sleep 15
    Run @('stop', '-t', '60', 'flume-backfill')
    Run @('exec', 'namenode', 'hdfs', 'dfs', '-du', '-h', "$HDFS/crypto")
}

function Test-Running([string]$Name) {
    return ((Get-Out @('inspect', '-f', '{{.State.Status}}', $Name)) -eq 'running')
}

function Select-Spark {
    if (-not (Test-Running 'spark-master')) {
        Run @('start', 'spark-master')
        Start-Sleep 5
        if (-not (Test-Running 'spark-master')) { Stop-Here 'The spark-master container is not running.' }
    }
    return @{ Name = 'spark-master'; Submit = '/spark/bin/spark-submit' }
}

function Step-Spark {
    Title 'STEP 3 of 4: Spark cleaning, market analysis and ML'
    Set-HdfsUser
    $spark = Select-Spark
    $c = $spark.Name
    Say "Using the Spark container '$c'" 'Green'
    Run @('exec', '-u', 'root', $c, 'python3', '--version')

    Get-Out @('exec', '-u', 'root', $c, 'python3', '-c', 'import numpy') | Out-Null
    if ($Code -ne 0) {
        Say 'Spark ML needs numpy. Installing it in the Spark container...'
        for ($i = 1; $i -le 3; $i++) {
            Run @('exec', '-u', 'root', $c, 'sh', '-c', 'if command -v apk >/dev/null; then apk add --no-cache py3-numpy; else python3 -m pip install -q numpy==1.26.4; fi')
            Get-Out @('exec', '-u', 'root', $c, 'python3', '-c', 'import numpy') | Out-Null
            if ($Code -eq 0) { break }
            Start-Sleep 10
        }
        if ($Code -ne 0) { Stop-Here "Could not install numpy in '$c'." }
    }

    $inputs = @()
    foreach ($p in '/crypto/history', '/crypto/trades') {
        Get-Out @('exec', 'namenode', 'hdfs', 'dfs', '-test', '-d', "$HDFS$p") | Out-Null
        if ($Code -eq 0) { $inputs += "$HDFS$p" }
    }
    if ($inputs.Count -eq 0) { Stop-Here 'There are no trades in HDFS yet. Run the hdfs step first.' }

    # The job is copied in and the results copied out
    Run @('exec', '-u', 'root', $c, 'mkdir', '-p', '/tmp/bigdatap/output')
    Run @('cp', 'spark/batch_ml.py', "${c}:/tmp/bigdatap/batch_ml.py")
    if ($Code -ne 0) { Stop-Here 'Could not copy the job into the Spark container.' }
    Say 'Training 21 models (7 tasks x 3 algorithms). This takes several minutes; keep this window open.' 'Yellow'
    $sparkArgs = @('exec', '-u', 'root', '-e', "HADOOP_USER_NAME=$($env:HDFS_USER)", '-e', 'PYSPARK_PYTHON=python3',
                   '-e', 'PYTHONIOENCODING=utf-8', $c, $spark.Submit,
                   '--master', 'local[2]', '--driver-memory', '1500m', '--conf', 'spark.ui.showConsoleProgress=false',
                   '--conf', 'spark.hadoop.dfs.replication=1', '/tmp/bigdatap/batch_ml.py', '--input') + $inputs +
                 @('--out', '/tmp/bigdatap/output', '--hdfs-out', "$HDFS/crypto/batch")
    Run $sparkArgs
    if ($Code -ne 0) { Stop-Here 'The Spark job failed.' }
    New-Item -ItemType Directory -Force -Path 'spark\output' | Out-Null
    Run @('cp', "${c}:/tmp/bigdatap/output/.", 'spark/output')
    if ($Code -ne 0) { Stop-Here 'Spark finished, but its results could not be copied to spark\output.' }
    Say 'Results: spark\output\ML_RESULTS.md' 'Green'
}

function Step-Bars {
    Title 'PRICE DIRECTION: export 5-second bars from HDFS'
    Set-HdfsUser
    $spark = Select-Spark
    $c = $spark.Name
    $inputs = @()
    foreach ($p in '/crypto/history', '/crypto/trades') {
        Get-Out @('exec', 'namenode', 'hdfs', 'dfs', '-test', '-d', "$HDFS$p") | Out-Null
        if ($Code -eq 0) { $inputs += "$HDFS$p" }
    }
    if ($inputs.Count -eq 0) { Stop-Here 'There are no trades in HDFS yet.' }
    Run @('exec', '-u', 'root', $c, 'mkdir', '-p', '/tmp/bigdatap/direction')
    foreach ($f in 'batch_ml.py', 'export_bars.py') {
        Run @('cp', "spark/$f", "${c}:/tmp/bigdatap/$f")
        if ($Code -ne 0) { Stop-Here "Could not copy $f into the Spark container." }
    }
    Say 'Spark is reading all trades. Keep this window open.' 'Yellow'
    $sparkArgs = @('exec', '-u', 'root', '-e', "HADOOP_USER_NAME=$($env:HDFS_USER)", '-e', 'PYSPARK_PYTHON=python3',
                   '-e', 'PYTHONIOENCODING=utf-8', $c, $spark.Submit, '--master', 'local[2]', '--driver-memory', '1500m',
                   '--conf', 'spark.ui.showConsoleProgress=false', '--py-files', '/tmp/bigdatap/batch_ml.py',
                   '/tmp/bigdatap/export_bars.py', '--input') + $inputs + @('--out', '/tmp/bigdatap/direction/bars_5s.csv.gz')
    Run $sparkArgs
    if ($Code -ne 0) { Stop-Here 'The export failed.' }
    New-Item -ItemType Directory -Force -Path 'spark\direction' | Out-Null
    Run @('cp', "${c}:/tmp/bigdatap/direction/bars_5s.csv.gz", 'spark/direction/bars_5s.csv.gz')
    if ($Code -ne 0) { Stop-Here 'The bars could not be copied to spark\direction.' }
    Say 'Saved: spark\direction\bars_5s.csv.gz' 'Green'
}

function Step-Save {
    Title 'SAVE: processed data, results and models in HDFS'
    Set-HdfsUser
    Say 'Restarting Flume so it uses the corrected settings (fewer, larger files)'
    Run @('restart', 'flume-agent2')

    $spark = Select-Spark
    $c = $spark.Name
    Run @('exec', '-u', 'root', $c, 'mkdir', '-p', '/tmp/bigdatap')
    foreach ($f in 'batch_ml.py', 'export_bars.py') {
        Run @('cp', "spark/$f", "${c}:/tmp/bigdatap/$f")
        if ($Code -ne 0) { Stop-Here "Could not copy $f into the Spark container." }
    }
    Say 'Spark is cleaning all trades and saving them as Parquet. Keep this window open.' 'Yellow'
    Run @('exec', '-u', 'root', '-e', "HADOOP_USER_NAME=$($env:HDFS_USER)", '-e', 'PYSPARK_PYTHON=python3',
          '-e', 'PYTHONIOENCODING=utf-8', $c, $spark.Submit, '--master', 'local[2]', '--driver-memory', '1500m',
          '--conf', 'spark.ui.showConsoleProgress=false', '--conf', 'spark.hadoop.dfs.replication=1',
          '--py-files', '/tmp/bigdatap/batch_ml.py', '/tmp/bigdatap/export_bars.py',
          '--input', "$HDFS/crypto/history", "$HDFS/crypto/trades", '--hdfs-out', "$HDFS/crypto/batch")
    if ($Code -ne 0) { Stop-Here 'Spark could not save the processed data.' }

    $user = @('exec', '-e', "HADOOP_USER_NAME=$($env:HDFS_USER)", 'namenode', 'hdfs', 'dfs', '-D', 'dfs.replication=1')
    foreach ($x in @(@('spark/output', 'batch/results'), @('ml/results', 'ml/price_direction'))) {
        $tmp = "/tmp/bigdatap/$($x[1])"
        Run @('exec', 'namenode', 'mkdir', '-p', $tmp)
        Run @('cp', "$($x[0])/.", "namenode:$tmp")
        $parent = $x[1].Split('/')[0]
        Run ($user + @('-mkdir', '-p', "$HDFS/crypto/$parent"))
        Run ($user + @('-put', '-f', $tmp, "$HDFS/crypto/$parent/"))
        if ($Code -ne 0) { Stop-Here "Could not save $($x[0]) in HDFS." }
    }
    Run @('exec', 'namenode', 'hdfs', 'dfs', '-du', '-h', "$HDFS/crypto", "$HDFS/crypto/batch", "$HDFS/crypto/ml")
}

function Check([string]$Name, [bool]$Ok, [string]$Detail) {
    if ($Ok) { Say "  [ OK ]     $Name - $Detail" 'Green' }
    else { Say "  [PROBLEM]  $Name - $Detail" 'Red'; $script:Problems++ }
}

# Time of the newest row of each measurement in InfluxDB
function Get-Newest {
    Get-Out @('cp', 'flink/verify.flux', 'influxdb:/tmp/verify.flux') | Out-Null
    $seen = @{}
    foreach ($l in (Get-Out @('exec', 'influxdb', 'influx', 'query', '--raw', '-f', '/tmp/verify.flux'))) {
        if ("$l" -match '(\d{4}-\d\d-\d\dT[0-9:.]+Z)' ) {
            $when = [datetimeoffset]::Parse($Matches[1], [Globalization.CultureInfo]::InvariantCulture)
            if ("$l" -match '((flink|batch)_[a-z]+(_[a-z]+)?)') { $seen[$Matches[1]] = $when }
        }
    }
    return $seen
}

function Step-Verify {
    $script:Problems = 0
    Title 'VERIFY: every part, in the order of the data'
    Get-Out @('info') | Out-Null
    if ($Code -ne 0) { Stop-Here 'Docker is not running.' }

    Say ''; Say '1. Sources -> Python producers -> Kafka'
    $before = @{}
    $topics = 'crypto-trades-bybit', 'crypto-trades-kraken', 'flink-metrics-10s'
    foreach ($t in $topics) { $before[$t] = Get-Offsets $t 'latest' }
    Say '   (counting new messages for 60 seconds)'; Start-Sleep 60
    $new = @{}
    foreach ($t in $topics) { $new[$t] = (Get-Offsets $t 'latest') - $before[$t] }
    foreach ($x in 'bybit', 'kraken') {
        $t = "crypto-trades-$x"
        Check "Producer $x" ($new[$t] -gt 0) "$($new[$t]) new trades, $($before[$t] + $new[$t]) in the topic"
    }

    Say ''; Say '2. Real-time: Flink -> InfluxDB -> Grafana'
    $jobs = @()
    try { $jobs = @((Invoke-RestMethod "$FlinkUrl/jobs/overview" -TimeoutSec 15).jobs | Where-Object { $_.state -eq 'RUNNING' }) } catch { }
    $direct = @($jobs | Where-Object { $_.name -eq $DirectJob }).Count -gt 0
    $names = if ($direct) { @($DirectJob) } else { $SpreadJob, $AlertJob }
    foreach ($n in $names) {
        $j = @($jobs | Where-Object { $_.name -like "*$n" })
        if ($j.Count -gt 0) { Check "Flink job" $true "$($j[0].name)" } else { Check "Flink job" $false "'$n' is not running. Run -Step flink" }
    }
    if (-not $direct) { Check 'Flink results' ($new['flink-metrics-10s'] -gt 0) "$($new['flink-metrics-10s']) new rows in 60 seconds" }
    $seen = Get-Newest
    foreach ($m in 'flink_metrics', 'flink_spread', 'flink_gap_avg') {
        if ($seen[$m]) {
            $age = [int]([datetimeoffset]::UtcNow - $seen[$m]).TotalSeconds
            Check "InfluxDB $m" ($age -lt 300) "newest row is $age seconds old"
        } else { Check "InfluxDB $m" $false 'no data' }
    }
    foreach ($m in 'flink_alerts', 'batch_ml', 'batch_pred') {
        Check "InfluxDB $m" ([bool]$seen[$m]) $(if ($seen[$m]) { 'has data' } else { 'no data' })
    }
    $g = $null
    try { $g = Invoke-RestMethod 'http://localhost:3000/api/health' -TimeoutSec 15 } catch { }
    Check 'Grafana' ($g -and $g.database -eq 'ok') $(if ($g) { "version $($g.version)" } else { 'not answering' })

    Say ''; Say '3. Batch: Kafka -> Flume -> HDFS'
    Check 'Flume agent 2' (Test-Running 'flume-agent2') 'container running'
    $lag = 0; $rows = 0
    foreach ($l in (Get-Out @('exec', 'kafka', "$KBIN/kafka-consumer-groups.sh", '--bootstrap-server', 'localhost:9092', '--describe', '--group', 'flume-hdfs-consumer'))) {
        $f = "$l".Trim() -split '\s+'
        if ($f[0] -eq 'flume-hdfs-consumer' -and $f.Count -ge 6 -and $f[5] -match '^\d+$') { $rows++; $lag += [long]$f[5] }
    }
    Check 'Flume keeps up' ($rows -gt 0 -and $lag -lt 5000) "$lag trades waiting in Kafka"
    $folders = [ordered]@{ 'trades' = 'raw trades, live from Flume'; 'history' = 'raw trades, full copy of Kafka'
                           'batch/clean_trades' = 'clean trades (Parquet)'; 'batch/features' = 'features for ML'
                           'batch/models' = 'Spark models'; 'batch/results' = 'Spark results'
                           'ml/price_direction' = 'price direction models and results' }
    foreach ($k in $folders.Keys) {
        $o = @(Get-Out @('exec', 'namenode', 'hdfs', 'dfs', '-count', "$HDFS/crypto/$k"))
        $f = if ($o.Count) { "$($o[-1])".Trim() -split '\s+' } else { @() }
        if ($f.Count -ge 3 -and $f[2] -match '^\d+$' -and [long]$f[2] -gt 0) {
            Check "HDFS /crypto/$k" $true "$($folders[$k]): $($f[1]) files, $([math]::Round([long]$f[2] / 1MB, 1)) MB"
        } else { Check "HDFS /crypto/$k" $false "$($folders[$k]) not found. Run -Step save" }
    }

    Say ''; Say '4. Spark and ML'
    Check 'Spark container' (Test-Running 'spark-master') 'ready to run jobs'
    Check 'Spark ML results' (Test-Path 'spark\output\ML_RESULTS.md') 'spark\output\ML_RESULTS.md'
    Check 'Price direction results' (Test-Path 'ml\results\DIRECTION_RESULTS.md') 'ml\results\DIRECTION_RESULTS.md'
    Say ''
    if ($Problems -eq 0) { Say 'EVERYTHING WORKS' 'Green' } else { Say "PROBLEMS FOUND: $Problems" 'Red' }
}

function Get-FlinkJobs {
    try { return @((Invoke-RestMethod "$FlinkUrl/jobs/overview" -TimeoutSec 15).jobs | Where-Object { $_.state -eq 'RUNNING' }) }
    catch { Stop-Here 'Flink is not answering on http://localhost:8082' }
}

# Swaps one SQL job for its Python version. Puts the SQL job back if the Python one does not produce results.
function Switch-ToPython([string]$Kind, [string]$Name, [string]$SqlFile, [string]$Topic) {
    $py = "PyFlink: $Name"
    if (Get-FlinkJobs | Where-Object { $_.name -eq $py }) { Say "Already running in Python: $Name" 'Green'; return }
    $old = @(Get-FlinkJobs | Where-Object { $_.name -eq $Name })
    foreach ($j in $old) { Run @('exec', 'flink-jobmanager', '/opt/flink/bin/flink', 'cancel', $j.jid) }
    if ($old.Count -gt 0) { Start-Sleep 10 }
    $before = Get-Offsets $Topic 'latest'
    Run @('exec', 'flink-jobmanager', '/opt/flink/bin/flink', 'run', '-d', '-pyclientexec', 'python3', '-pyexec', 'python3', '-py', '/opt/flink/jobs/pyflink_jobs.py', $Kind)
    $works = $false
    if ($Code -eq 0) {
        Say 'Submitted. Waiting for its first results (up to 4 minutes)...'
        for ($i = 0; $i -lt 16; $i++) {
            Start-Sleep 15
            if (-not (Get-FlinkJobs | Where-Object { $_.name -eq $py })) { continue }
            if ((Get-Offsets $Topic 'latest') -gt $before) { $works = $true; break }
        }
    }
    if ($works) { Say "Now running in Python: $Name" 'Green'; return }

    Say 'The Python version did not work. Putting the SQL version back...' 'Yellow'
    try { $all = @((Invoke-RestMethod "$FlinkUrl/jobs/overview" -TimeoutSec 15).jobs) } catch { $all = @() }
    foreach ($j in @($all | Where-Object { $_.name -eq $py -and $_.state -notin 'CANCELED', 'FAILED', 'FINISHED' })) {
        Run @('exec', 'flink-jobmanager', '/opt/flink/bin/flink', 'cancel', $j.jid)
    }
    Start-Sleep 10
    Run @('exec', 'flink-jobmanager', '/opt/flink/bin/sql-client.sh', 'embedded', '-f', "/opt/flink/jobs/$SqlFile")
    Start-Sleep 15
    if (Get-FlinkJobs | Where-Object { $_.name -eq $Name }) { Stop-Here "The Python version of '$Name' failed. The SQL version is running again." }
    Stop-Here "The Python version of '$Name' failed, and the SQL version did not restart."
}

function Step-Flink {
    Title 'FLINK: both Python jobs'
    Get-Out @('exec', 'flink-jobmanager', 'python3', '-c', 'import pyflink.table') | Out-Null
    if ($Code -ne 0) {
        Say 'PyFlink is not installed in the Flink container. Installing it (a large download)...' 'Yellow'
        for ($i = 1; $i -le 3; $i++) {
            Run @('exec', '-u', 'root', 'flink-jobmanager', 'python3', '-m', 'pip', 'install', '-q', '--timeout', '120', '--retries', '10', 'apache-flink==1.20.0')
            if ($Code -eq 0) { break }
        }
        if ($Code -ne 0) { Stop-Here 'Could not install PyFlink. Your SQL jobs were not touched.' }
    }
    foreach ($t in 'flink-metrics-10s', 'flink-spread-1m', 'flink-alerts', 'flink-gap-avg') {
        Run @('exec', 'kafka', "$KBIN/kafka-topics.sh", '--bootstrap-server', 'localhost:9092', '--create', '--if-not-exists', '--topic', $t, '--partitions', '1', '--replication-factor', '1')
    }
    Switch-ToPython 'spread' $SpreadJob 'submit_spread_job.sql' 'flink-spread-1m'
    Switch-ToPython 'alerts' $AlertJob 'submit_alerts_job.sql' 'flink-gap-avg'
    Stop-FlinkJobs @($DirectJob)
}

function Stop-FlinkJobs([string[]]$Names) {
    try { $all = @((Invoke-RestMethod "$FlinkUrl/jobs/overview" -TimeoutSec 15).jobs) } catch { $all = @() }
    foreach ($j in @($all | Where-Object { $_.name -in $Names -and $_.state -notin 'CANCELED', 'FAILED', 'FINISHED' })) {
        Run @('exec', 'flink-jobmanager', '/opt/flink/bin/flink', 'cancel', $j.jid)
    }
}

# Flink writes to InfluxDB itself, without Kafka in the middle. Go back with -Step flink
function Step-Direct {
    Title 'FLINK: straight to InfluxDB'
    if (Get-FlinkJobs | Where-Object { $_.name -eq $DirectJob }) { Say 'Already running.' 'Green'; return }
    $both = "PyFlink: $SpreadJob", "PyFlink: $AlertJob", $SpreadJob, $AlertJob
    Get-Out @('exec', 'flink-taskmanager', 'python3', '-c', 'import pyflink.table') | Out-Null
    if ($Code -ne 0) { Stop-Here 'The flink-taskmanager container has no PyFlink. Your current jobs were not touched.' }

    $envFile = @{}
    foreach ($l in (Get-Content .env)) { if ($l -match '^\s*([A-Z_]+)\s*=\s*(.*?)\s*$') { $envFile[$Matches[1]] = $Matches[2].Trim('"', "'") } }
    # docker takes these values from this window, so the token is never shown or logged
    $env:INFLUX_URL = 'http://influxdb:8086'
    $env:INFLUX_TOKEN = $envFile['DOCKER_INFLUXDB_INIT_ADMIN_TOKEN']
    $env:INFLUX_ORG = $envFile['DOCKER_INFLUXDB_INIT_ORG']
    $env:INFLUX_BUCKET = $envFile['DOCKER_INFLUXDB_INIT_BUCKET']
    Run @('exec', '-e', 'INFLUX_URL', '-e', 'INFLUX_TOKEN', '-e', 'INFLUX_ORG', '-e', 'INFLUX_BUCKET', 'flink-jobmanager',
          '/opt/flink/bin/flink', 'run', '-d', '-pyclientexec', 'python3', '-pyexec', 'python3',
          '-pyfs', '/opt/flink/jobs/pyflink_jobs.py', '-py', '/opt/flink/jobs/pyflink_direct.py')
    $submitted = $Code -eq 0
    Remove-Item Env:INFLUX_TOKEN -ErrorAction SilentlyContinue

    if ($submitted) {
        Say 'Submitted next to your current jobs. Watching it for 2 minutes...'
        for ($i = 0; $i -lt 8; $i++) { Start-Sleep 15; $ok = [bool](Get-FlinkJobs | Where-Object { $_.name -eq $DirectJob }) }
    }
    if (-not $submitted -or -not $ok) {
        Stop-FlinkJobs @($DirectJob)
        Stop-Here 'The direct job did not stay running. Your current jobs were not touched and still work.'
    }

    Say 'It is stable. Stopping the two Kafka jobs, so only the direct job writes...'
    Stop-FlinkJobs $both
    $from = [datetimeoffset]::UtcNow.AddSeconds(20)
    $missing = @('flink_metrics', 'flink_spread', 'flink_gap_avg')
    for ($i = 0; $i -lt 12 -and $missing.Count -gt 0; $i++) {
        Start-Sleep 15
        $new = Get-Newest
        $missing = @($missing | Where-Object { -not ($new[$_] -and $new[$_] -gt $from) })
    }
    if ($missing.Count -eq 0) {
        Say 'WORKS: Flink now writes straight to InfluxDB. Grafana shows the same dashboards.' 'Green'
        Say 'To go back to the Kafka version: -Step flink' 'Green'
        return
    }
    Say "No new data in: $($missing -join ', '). Putting the two Kafka jobs back..." 'Yellow'
    Step-Flink
    Stop-Here 'The direct job ran but its data did not arrive. The two Kafka jobs are running again.'
}

function Step-Status {
    Title 'STATUS'
    Run @('ps', '--format', 'table {{.Names}}\t{{.Status}}')
    Get-FlinkJobs | ForEach-Object { Say "Flink job running: $($_.name)" }
    Run @('exec', 'namenode', 'hdfs', 'dfs', '-du', '-h', "$HDFS/crypto")
    Say ''
    Say 'Open these for your screenshots:' 'Green'
    Say '  Kafka UI   http://localhost:8090'
    Say '  Flink      http://localhost:8082'
    Say '  HDFS       http://localhost:9870/explorer.html#/crypto'
    Say '  Grafana    http://localhost:3000/d/kraken-bybit-spread'
    Say '  ML page    http://localhost:3000/d/crypto-ml'
    Say '  ML results spark\output\ML_RESULTS.md'
}

Title "BigDataP run: $Step, $(Get-Date -Format 'yyyy-MM-dd')"
if ($Step -in 'all', 'check', 'bars') { Step-Check }
if ($Step -in 'all', 'hdfs') { Step-Hdfs }
if ($Step -in 'all', 'spark') { Step-Spark }
if ($Step -in 'all', 'flink', 'pyflink') { Step-Flink }
if ($Step -eq 'direct') { Step-Direct }
if ($Step -eq 'bars') { Step-Bars }
if ($Step -eq 'save') { Step-Save }
if ($Step -in 'save', 'verify') { Step-Verify }
if ($Step -in 'all', 'flink', 'pyflink', 'status') { Step-Status }
Say ''; Say "FINISHED: $Step" 'Green'
