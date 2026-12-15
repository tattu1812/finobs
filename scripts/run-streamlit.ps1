<#
.SYNOPSIS
  Chạy dashboard Streamlit của FinObs (snapshot / live / historical) trên http://localhost:8501.

.DESCRIPTION
  Script này chỉ tạo venv riêng (.venv-streamlit), cài thư viện của dashboard và chạy Streamlit trên máy.
  Nó KHÔNG bật/tắt Docker, KHÔNG seed/replay dữ liệu và chỉ gửi GET tới API read-only.

  .\scripts\run-streamlit.ps1                       snapshot (demo offline, không cần Docker)
  .\scripts\run-streamlit.ps1 -Mode live            đọc API finobs-it tại http://127.0.0.1:18090
  .\scripts\run-streamlit.ps1 -Mode live -ApiUrl http://127.0.0.1:18090 -Port 8502
  .\scripts\run-streamlit.ps1 -Mode historical      bằng chứng E2E đã kiểm chứng + báo cáo pilot qua API
  .\scripts\run-streamlit.ps1 -Test                 ruff + pytest tests/streamlit_app (không cần Docker)
#>
[CmdletBinding()]
param(
    [ValidateSet("snapshot", "live", "historical")]
    [string]$Mode = "snapshot",
    [string]$ApiUrl = "http://127.0.0.1:18090",
    [int]$Port = 8501,
    [string]$Address = "127.0.0.1",
    [ValidateSet("UTC", "Asia/Ho_Chi_Minh")]
    [string]$Tz = "UTC",
    [switch]$Test
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
$App = Join-Path $Root "streamlit_app"
$Venv = Join-Path $Root ".venv-streamlit"
$Py = Join-Path $Venv "Scripts\python.exe"
$env:PYTHONUTF8 = "1"
$env:PYTHONIOENCODING = "utf-8"

function Invoke-Checked([string]$Exe, [string[]]$Arguments) {
    # PowerShell 5.1: stderr của chương trình ngoài bị coi là lỗi khi ErrorActionPreference=Stop. Chỉ dựa vào exit code.
    $previous = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try { & $Exe @Arguments 2>&1 | ForEach-Object { "$_" } } finally { $ErrorActionPreference = $previous }
    if ($LASTEXITCODE -ne 0) { throw "Command failed (exit $LASTEXITCODE): $Exe $($Arguments -join ' ')" }
}

if ($ApiUrl -match "://[^/]*@") { throw "FINOBS_API_URL must not contain credentials." }
if ($ApiUrl -notmatch "^https?://") { throw "ApiUrl must start with http:// or https://" }

if (-not (Test-Path $Py)) {
    Write-Host "Creating .venv-streamlit ..."
    if (Get-Command py -ErrorAction SilentlyContinue) { Invoke-Checked "py" @("-3.12", "-m", "venv", $Venv) }
    else { Invoke-Checked "python" @("-m", "venv", $Venv) }
}
# Cài lại khi requirements đổi (so mã băm), không cài lại mỗi lần chạy.
$reqFiles = @((Join-Path $App "requirements.txt"), (Join-Path $App "requirements-dev.txt"))
$hash = ($reqFiles | ForEach-Object { (Get-FileHash $_ -Algorithm SHA256).Hash }) -join ""
$marker = Join-Path $Venv ".dashboard-installed"
if (-not (Test-Path $marker) -or (Get-Content $marker -Raw).Trim() -ne $hash) {
    Write-Host "Installing dashboard requirements ..."
    Invoke-Checked $Py @("-m", "pip", "install", "--quiet", "-r", (Join-Path $App "requirements-dev.txt"))
    Set-Content -Path $marker -Value $hash -Encoding ascii
}

if ($Test) {
    Set-Location $Root
    Invoke-Checked $Py @("-m", "ruff", "check", "streamlit_app", "tests/streamlit_app")
    Invoke-Checked $Py @("-m", "pytest", "tests/streamlit_app", "-q", "-p", "no:cacheprovider")
    Write-Host "OK: dashboard tests passed"
    return
}

$env:FINOBS_DASHBOARD_MODE = $Mode
$env:FINOBS_API_URL = $ApiUrl
$env:FINOBS_DASHBOARD_TZ = $Tz
Write-Host "FinObs dashboard: mode=$Mode  api=$ApiUrl  ->  http://localhost:$Port  (Ctrl+C to stop)"
Set-Location $App
& $Py -m streamlit run app.py --server.port $Port --server.address $Address
