<#
.SYNOPSIS
  Giao diện lệnh thống nhất cho kiểm thử tích hợp FinObs trên Windows (stack test cách ly "finobs-it").

.DESCRIPTION
  Mọi lệnh Docker đi qua tools/e2e/stack.py, luôn có "-p finobs-it --env-file .env.it" và
  infra/docker-compose.it.yml: không chạm stack thật (project "finobs"), không chạy producer sàn thật,
  không gửi Telegram, không gọi LLM trả phí.

  .\scripts\finobs.ps1 preflight          kiểm môi trường (Python, Docker, cổng, đĩa, cách ly)
  .\scripts\finobs.ps1 setup              tạo .venv-it + cài thư viện test
  .\scripts\finobs.ps1 up-test [-Ops]     dựng stack test (+Grafana/Marquez/Airflow/API với -Ops)
  .\scripts\finobs.ps1 health             trạng thái dịch vụ (JSON); -Wait 600 để chờ
  .\scripts\finobs.ps1 seed-test          nạp bộ golden synthetic qua Kafka
  .\scripts\finobs.ps1 test-unit          ruff + toàn bộ unit test (không cần Docker)
  .\scripts\finobs.ps1 test-integration   Spark silver/gold + Airflow/reconcile trong container (không mạng)
  .\scripts\finobs.ps1 test-e2e           golden + faults live + RCA + API + agent(fake LLM) + giám sát
  .\scripts\finobs.ps1 test-faults        chỉ phần tiêm lỗi FT01-FT10, FT12 + RCA
  .\scripts\finobs.ps1 test-recovery      restart Spark/collector/detector, mất PostgreSQL
  .\scripts\finobs.ps1 test-performance   profile load, P50/P95/P99 từng tầng
  .\scripts\finobs.ps1 test-all           e2e + recovery + performance + golden lần 2 (~1,5-2 giờ)
  .\scripts\finobs.ps1 ops-check          Grafana, Marquez, Airflow, API (cần up-test -Ops)
  .\scripts\finobs.ps1 catalog-stress     commit đồng thời vào Iceberg REST (kiểm BUG-15, không lỗi = PASS)
  .\scripts\finobs.ps1 pilot-plan         kế hoạch pilot dữ liệu thật 1 giờ (CHỈ đọc index, không chạy)
  .\scripts\finobs.ps1 stop-test          dừng stack test, GIỮ container + volume (bật lại bằng up-test)
  .\scripts\finobs.ps1 demo               smoke E2E rồi mở API live (cần -Ops khi up-test)
  .\scripts\finobs.ps1 logs [-Service x]  log stack test
  .\scripts\finobs.ps1 down-test [-Volumes]  tắt stack test (-Volumes xóa CHỈ volume finobs-it_*)
#>
[CmdletBinding()]
param(
    [Parameter(Position = 0, Mandatory = $true)]
    [ValidateSet("preflight", "setup", "up-test", "health", "seed-test", "test-unit", "test-integration",
                 "test-e2e", "test-faults", "test-recovery", "test-performance", "test-all", "ops-check",
                 "catalog-stress", "pilot-plan", "demo", "logs", "stop-test", "down-test")]
    [string]$Command,
    [switch]$Ops,
    [switch]$Build,
    [switch]$Volumes,
    [int]$Wait = 0,
    [string]$Service = "",
    [int]$Seed = 7
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root
$env:PYTHONUTF8 = "1"
$env:PYTHONIOENCODING = "utf-8"
$Py = Join-Path $Root ".venv-it\Scripts\python.exe"

$UnitModules = @(
    "tests.test_producer_sinks", "tests.test_kraken_adapter", "tests.test_binance_official", "tests.test_injector",
    "tests.test_agent_tools", "tests.test_metric_store", "tests.test_rca_heuristic",
    "tests.test_trade_count_collector", "tests.test_freshness_collector", "tests.test_trading_calendar",
    "tests.test_pipeline_health", "tests.test_gap_detection", "tests.test_reconcile",
    "tests.test_sketch_profiler", "tests.test_slo_engine", "tests.test_rca_incidents", "tests.test_eval_v2",
    "tests.test_detectors", "tests.test_react_agent", "tests.test_readonly_tools", "tests.test_reconcile_backfill",
    "tests.test_replay", "tests.test_sprint5_baseline", "tests.test_detectors_s6", "tests.test_detector_runner",
    "tests.test_sprint6_eval", "tests.test_agent_s6", "tests.test_export_day", "tests.test_infra_robustness",
    "tests.test_historical_replay", "tests.test_volatile_replay", "tests.test_sprint6_artifact_audit",
    "tests.test_sprint6_coverage", "tests.test_sprint6_preflight", "tests.test_bronze_two_sources",
    "tests.test_bocpd", "tests.test_detectors_s7", "tests.test_s9_api", "tests.test_s9_methods",
    "tests.test_sprint8_results", "tests.test_integration_tooling", "tests.test_pilot_historical", "tests.test_real_audit"
)

function Invoke-Checked([string]$Exe, [string[]]$Arguments) {
    # PowerShell 5.1: stderr của chương trình ngoài + ErrorActionPreference=Stop bị coi là lỗi chặn
    # (vd. DeprecationWarning). Chỉ dựa vào exit code.
    $previous = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try { & $Exe @Arguments 2>&1 | ForEach-Object { "$_" } } finally { $ErrorActionPreference = $previous }
    if ($LASTEXITCODE -ne 0) { throw "Lệnh thất bại (exit $LASTEXITCODE): $Exe $($Arguments -join ' ')" }
}

function Initialize-Venv {
    if (-not (Test-Path $Py)) {
        $base = (Get-Command py -ErrorAction SilentlyContinue)
        if ($base) { Invoke-Checked "py" @("-3.12", "-m", "venv", ".venv-it") }
        else { Invoke-Checked "python" @("-m", "venv", ".venv-it") }
    }
    $marker = Join-Path $Root ".venv-it\.installed"
    if (-not (Test-Path $marker)) {
        Invoke-Checked $Py @("-m", "pip", "install", "--quiet", "-r", "requirements-test.txt", "-r", "requirements-eval.txt",
                             "-r", "requirements-observability.txt", "-r", "requirements-api.txt",
                             "confluent-kafka==2.6.1", "ruff==0.9.10", "jsonschema==4.26.0", "httpx")
        New-Item -ItemType File -Path $marker | Out-Null
    }
}

function Invoke-Stack([string[]]$Arguments) { Invoke-Checked $Py (@("tools/e2e/stack.py") + $Arguments) }
function Invoke-E2E([string[]]$Arguments) { Invoke-Checked $Py (@("tools/e2e/run_e2e.py") + $Arguments) }

switch ($Command) {
    "setup" { Initialize-Venv; Write-Host "OK: .venv-it sẵn sàng" }
    "preflight" {
        Initialize-Venv
        if (-not (Test-Path (Join-Path $Root ".env.it"))) { Invoke-Checked $Py @("tools/e2e/preflight.py", "--fix") }
        else { Invoke-Checked $Py @("tools/e2e/preflight.py") }
    }
    "up-test" {
        Initialize-Venv
        Invoke-Checked $Py @("tools/e2e/preflight.py")
        $a = @("up"); if ($Ops) { $a += "--ops" }; if ($Build) { $a += "--build" }
        Invoke-Stack $a
        Invoke-Stack @("health", "--wait", "900")
    }
    "health" {
        Initialize-Venv
        $a = @("health"); if ($Wait -gt 0) { $a += @("--wait", "$Wait") }
        Invoke-Stack $a
    }
    "seed-test" {
        Initialize-Venv
        $run = "seed-" + (Get-Date).ToUniversalTime().ToString("yyyyMMddTHHmmssZ")
        New-Item -ItemType Directory -Force -Path (Join-Path $Root "reports\integration\$run") | Out-Null
        Invoke-Checked "docker" @("compose", "-p", "finobs-it", "--env-file", ".env.it", "-f", "infra/docker-compose.yml",
                                  "-f", "infra/docker-compose.it.yml", "--profile", "synthetic", "run", "--rm", "-T",
                                  "synthetic-producer", "--profile", "golden", "--kafka", "kafka:29092",
                                  "--namespace", "synth", "--summary-out", "/reports/$run/golden.json")
        Write-Host "Tóm tắt: reports\integration\$run\golden.json"
    }
    "test-unit" {
        Initialize-Venv
        Invoke-Checked $Py @("-m", "ruff", "check", ".")
        Invoke-Checked $Py (@("-m", "unittest") + $UnitModules)
        Invoke-Checked $Py @("platform/contracts/validate.py", "--in", "tests/fixtures/raw")
        Invoke-Checked $Py @("platform/contracts/validate.py", "--in", "tests/fixtures/invalid", "--expect-invalid", "--show", "0")
        Invoke-Checked $Py @("-c", "from observability.slo.slo_engine import validate_slo_file; validate_slo_file(); print('SLO YAML OK')")
    }
    "test-integration" {
        $repo = $Root -replace "\\", "/"
        Invoke-Checked "docker" @("run", "--rm", "--network", "none", "--hostname", "localhost", "-v", "${repo}:/repo:ro", "-w", "/repo",
            "-e", "PYTHONDONTWRITEBYTECODE=1", "finobs-spark:local", "sh", "-c",
            'PYTHONPATH=/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip) python3 -m unittest tests.test_silver_gold -v')
        Invoke-Checked "docker" @("run", "--rm", "--network", "none", "-v", "${repo}:/workspace:ro", "-w", "/workspace",
            "-e", "PYTHONDONTWRITEBYTECODE=1", "--entrypoint", "python", "finobs-airflow:local", "-m", "unittest",
            "tests.test_reconcile", "tests.test_gap_detection", "tests.test_reconcile_backfill",
            "tests.test_binance_official", "tests.test_airflow_reconcile", "-v")
    }
    "test-e2e" { Initialize-Venv; Invoke-E2E @("--suite", "e2e", "--seed", "$Seed") }
    "test-faults" { Initialize-Venv; Invoke-E2E @("--suite", "faults", "--seed", "$Seed") }
    "test-recovery" { Initialize-Venv; Invoke-E2E @("--suite", "recovery") }
    "test-performance" { Initialize-Venv; Invoke-E2E @("--suite", "performance") }
    "test-all" { Initialize-Venv; Invoke-E2E @("--suite", "all", "--seed", "$Seed") }
    "ops-check" {
        Initialize-Venv
        $run = (Get-Date).ToUniversalTime().ToString("yyyyMMddTHHmmssZ")
        Invoke-Checked $Py @("tools/e2e/ops_check.py", "--out", "reports/integration/ops-$run/ops-check.json")
    }
    "catalog-stress" {
        Initialize-Venv
        $run = (Get-Date).ToUniversalTime().ToString("yyyyMMddTHHmmssZ")
        Invoke-Checked $Py @("tools/e2e/catalog_stress.py", "--threads", "6", "--commits", "25",
                             "--out", "reports/integration/catalog-$run/stress.json")
    }
    "pilot-plan" {
        Initialize-Venv
        Invoke-Checked $Py @("tools/e2e/real_pilot.py", "plan", "--provenance",
            "reports/snapshot-index/194418672198530857-laptop-dir-20261212/provenance.json",
            "--start", "2026-12-05T11:00:00Z", "--end", "2026-12-05T12:00:00Z")
    }
    "stop-test" { Initialize-Venv; Invoke-Stack @("stop") }
    "demo" {
        Initialize-Venv
        Invoke-E2E @("--suite", "smoke", "--seed", "$Seed")
        $envIt = Get-Content (Join-Path $Root ".env.it") | Where-Object { $_ -match "^IT_API_PORT=" }
        $port = if ($envIt) { ($envIt -split "=", 2)[1] } else { "18090" }
        Write-Host "API live (nếu đã up-test -Ops): http://127.0.0.1:$port/docs ; Grafana: http://127.0.0.1:13000"
    }
    "logs" {
        Initialize-Venv
        $a = @("logs"); if ($Service) { $a += $Service }
        Invoke-Stack $a
    }
    "down-test" {
        Initialize-Venv
        $a = @("down"); if ($Volumes) { $a += "--volumes" }
        Invoke-Stack $a
    }
}
