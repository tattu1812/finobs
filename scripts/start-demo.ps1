# Resume the verified laptop installation. Does not create, reset or delete containers.
[CmdletBinding()]
param(
    [string]$DashboardRoot = "D:\ki1\Big Data\finobs\.claude\worktrees\finobs-streamlit-dashboard-295232",
    [switch]$MarketsOnly,
    [switch]$Live
)
$ErrorActionPreference = "Stop"
$env:PYTHONUTF8 = "1"
$env:PYTHONIOENCODING = "utf-8"
$root = Split-Path -Parent $PSScriptRoot
$store = "D:\ki1\Big Data\finobs-it-batch-warehouse-194418672198530857"

function Wait-DemoEndpoint([string]$Url, [int]$Seconds = 600) {
    $end = (Get-Date).AddSeconds($Seconds)
    do {
        try {
            $result = Invoke-RestMethod -Uri $Url -TimeoutSec 12
            if ($result.starting -ne $true) { return $result }
        } catch { Write-Verbose "Waiting for $Url" }
        Start-Sleep -Seconds 3
    } while ((Get-Date) -lt $end)
    throw "Not ready at $Url"
}

function Start-DemoGroup([string]$Project, [string[]]$Services) {
    $start = @()
    foreach ($service in $Services) {
        $name = "$Project-$service"
        $info = docker inspect $name | ConvertFrom-Json
        if ($LASTEXITCODE -or $info.Config.Labels.'com.docker.compose.project' -ne $Project) {
            throw "Missing verified test container $name"
        }
        foreach ($mount in $info.Mounts) {
            if ($mount.Type -ne "bind") { continue }
            if ($name -eq "finobs-it-batch-minio" -and $mount.Destination -eq "/data") {
                if ($mount.Source -ne $store -and $mount.Source -ne "/run/desktop/mnt/host/d/ki1/Big Data/finobs-it-batch-warehouse-194418672198530857") {
                    throw "Unexpected warehouse"
                }
            } elseif ($mount.RW) { throw "Unexpected writable bind mount on $name" }
        }
        if (-not $info.State.Running) { $start += $name }
    }
    if ($start.Count) {
        docker start @start
        if ($LASTEXITCODE) { throw "Cannot start $Project" }
    }
}

function Start-DemoUI([int]$ApiPort, [int]$WebPort, [switch]$Batch) {
    $base = "http://127.0.0.1:$ApiPort"
    if (-not (Get-NetTCPConnection -LocalPort $WebPort -State Listen -ErrorAction SilentlyContinue)) {
        & "$PSScriptRoot\run-history.ps1" -DashboardRoot $DashboardRoot -ApiPort $ApiPort -Port $WebPort -FourSources -Batch:$Batch
    }
    $null = Wait-DemoEndpoint "http://127.0.0.1:$WebPort/_stcore/health"
    $overview = Invoke-RestMethod -Uri "$base/demo/overview" -TimeoutSec 85
    if ($overview.items.Count -ne 40 -or ($overview.items.source | Sort-Object -Unique).Count -ne 4) {
        throw "Incomplete overview at $base"
    }
    Write-Output "http://127.0.0.1:$WebPort/  $($overview.backend)  $($overview.items.Count) instruments"
}

if ($Live) { & "$PSScriptRoot\start-live.ps1" }
Start-DemoUI 18091 8501
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) { throw "Docker CLI is missing" }
$dockerReady = docker info --format '{{.ServerVersion}}' 2>&1
if ($LASTEXITCODE) {
    docker desktop start
    if ($LASTEXITCODE) { throw "Docker Desktop is not ready" }
}
if (-not (Test-Path -LiteralPath "$store\finobs-warehouse")) { throw "Warehouse not mounted on D" }
$batchMounts = docker inspect finobs-it-batch-minio --format '{{json .Mounts}}' | ConvertFrom-Json
if (-not ($batchMounts | Where-Object { $_.Type -eq 'bind' -and $_.Destination -eq '/data' })) {
    throw "Expected the verified D drive batch warehouse"
}
Start-DemoGroup finobs-it-batch @("minio","iceberg-rest","trino")
$null = Wait-DemoEndpoint "http://127.0.0.1:18083/v1/info"
Start-DemoUI 18092 8502 -Batch
if (-not $MarketsOnly) {
    Start-DemoGroup finobs-it @("metrics-postgres","airflow-postgres","marquez-postgres","alert-sink",
        "alertmanager","prometheus","kafka","minio","grafana")
    $null = Wait-DemoEndpoint "http://127.0.0.1:29000/minio/health/ready"
    Start-DemoGroup finobs-it @("iceberg-rest","api","marquez-api","spark-master","spark-worker",
        "airflow-webserver","airflow-scheduler","pipeline-exporter")
    $null = Wait-DemoEndpoint "http://127.0.0.1:18181/v1/config"
    Start-DemoGroup finobs-it @("trino","metrics-collector","detector-runner")
    $null = Wait-DemoEndpoint "http://127.0.0.1:18081/v1/info"
    Start-DemoGroup finobs-it @("bronze-stream","silver-gold")
    $null = Wait-DemoEndpoint "http://127.0.0.1:18090/health"
    $null = Wait-DemoEndpoint "http://127.0.0.1:18080/health"
    & "$root\.venv-it\Scripts\python.exe" "$root\dashboards\market_demo\services.py" --wait
    if ($LASTEXITCODE) { throw "Some demonstration services are unavailable" }
}
