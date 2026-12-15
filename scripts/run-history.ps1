# Historical dashboard launcher. Original Streamlit checkout stays read-only.
[CmdletBinding()]
param(
    [Parameter(Mandatory=$true)][string]$DashboardRoot,
    [ValidateRange(1024,65535)][int]$ApiPort=18091,
    [ValidateRange(1024,65535)][int]$Port=8501,
    [switch]$Batch,
    [switch]$FourSources
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
$App = Join-Path $Root "streamlit_app"
if (-not (Test-Path -LiteralPath "$App\app.py")) {
    $App = Join-Path (Resolve-Path -LiteralPath $DashboardRoot).Path "streamlit_app"
}
$UiPython = Join-Path $DashboardRoot ".venv-streamlit\Scripts\python.exe"
if (Test-Path -LiteralPath "$Root\.venv-streamlit\Scripts\python.exe") {
    $UiPython = "$Root\.venv-streamlit\Scripts\python.exe"
}
$Python = Join-Path $Root ".venv-it\Scripts\python.exe"
$Db = Join-Path $Root "data\history-194418672198530857\dashboard.duckdb"
$Url = "http://127.0.0.1:$ApiPort"
foreach ($item in @($Db,$Python,$UiPython,"$App\app.py","$App\views")) {
    if (-not (Test-Path -LiteralPath $item)) { throw "Missing $item" }
}
if ($ApiPort -eq $Port) { throw "Two separate ports required" }
function Test-HistoryListener([int]$Number) {
    $tcp = New-Object System.Net.Sockets.TcpClient
    try { $tcp.Connect("127.0.0.1",$Number); return $true } catch { return $false } finally { $tcp.Dispose() }
}
if (Test-HistoryListener $Port) { throw "Port $Port already in use" }
$Run = Join-Path $Root ("reports\integration\bulk\ui-" + [guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $Run | Out-Null
$env:PYTHONUTF8 = "1"
$env:FINOBS_HISTORY_BACKEND = "duckdb"
if ($Batch) {
    $env:FINOBS_HISTORY_BACKEND = "trino"
    $env:TRINO_URL = "http://127.0.0.1:18083"
}
$env:PYTHONDONTWRITEBYTECODE = "1"
$env:OPENBLAS_NUM_THREADS = "1"
$env:OMP_NUM_THREADS = "1"
$env:MKL_NUM_THREADS = "1"
$env:NUMEXPR_NUM_THREADS = "1"
if (-not (Test-HistoryListener $ApiPort)) {
    $api = Start-Process -WindowStyle Hidden -FilePath $Python -WorkingDirectory $Root -PassThru `
        -ArgumentList @("-m","uvicorn","api.history:app","--host","127.0.0.1","--port",$ApiPort,"--no-access-log") `
        -RedirectStandardOutput "$Run\api.log" -RedirectStandardError "$Run\api-errors.log"
    Write-Output "API PID $($api.Id)"
    for ($i=0; $i -lt 200 -and -not (Test-HistoryListener $ApiPort); $i++) {
        if ($api.HasExited) { throw "API stopped, see $Run" }
        Start-Sleep -Milliseconds 500
    }
}
$summary = Invoke-RestMethod -Uri "$Url/history/summary" -TimeoutSec 10
if ($summary.snapshot_id -ne "194418672198530857" -or $summary.totals.bronze -ne 123535902) {
    throw "Unexpected backend at $Url"
}
if ($Batch -and $summary.backend -ne "trino") {
    throw "Trino verification unavailable. Check the batch report and restart this API."
}
if ($FourSources) {
    $spec = Invoke-RestMethod -Uri "$Url/openapi.json" -TimeoutSec 10
    if (-not $spec.paths.'/demo/overview') { throw "Restart the historical API for four-source support" }
}
# Streamlit resolves page paths relative to its entry point. Stage the unchanged views beside it.
Copy-Item -LiteralPath "$App\views" -Destination "$Run\views" -Recurse
@'
import os
import runpy
from datetime import date, time

import streamlit as st

if "_history_default" not in st.session_state:
    st.session_state.update(_history_default=True, mode="live", tz="Asia/Ho_Chi_Minh", window_preset="custom",
                            custom_date=date(2026, 12, 5), custom_time=time(18), custom_hours=1.0)
if "view" in st.query_params and "classic" not in st.query_params:
    st.session_state.pop("_classic", None)
if os.environ.get("FINOBS_MARKET_APP") and "classic" not in st.query_params and not st.session_state.get("_classic"):
    runpy.run_path(os.environ["FINOBS_MARKET_APP"], run_name="__main__")
else:
    st.session_state["_classic"] = True
    runpy.run_path(os.environ["FINOBS_HISTORY_APP"], run_name="__main__")
'@ | Set-Content -LiteralPath "$Run\history_ui.py" -Encoding ascii
$env:FINOBS_MARKET_APP = if ($FourSources) { Join-Path $Root "dashboards/market_demo/app.py" } else { "" }
$env:FINOBS_HISTORY_APP = "$App\app.py"
$env:FINOBS_DASHBOARD_MODE = "live"
$env:FINOBS_DASHBOARD_TZ = "Asia/Ho_Chi_Minh"
$env:FINOBS_HTTP_TIMEOUT_S = "35"
$env:FINOBS_API_URL = $Url
$dash = Start-Process -WindowStyle Hidden -FilePath $UiPython -WorkingDirectory $App -PassThru `
    -ArgumentList @("-m","streamlit","run",('"' + $Run + '\history_ui.py"'),"--server.port",$Port,
                    "--server.address","127.0.0.1","--server.headless","true","--browser.gatherUsageStats","false") `
    -RedirectStandardOutput "$Run\dashboard.log" -RedirectStandardError "$Run\dashboard-errors.log"
Write-Output "Streamlit PID $($dash.Id), logs $Run"
for ($i=0; $i -lt 60 -and -not (Test-HistoryListener $Port); $i++) {
    if ($dash.HasExited) { throw "Dashboard stopped, see $Run" }
    Start-Sleep -Milliseconds 500
}
Invoke-RestMethod "http://127.0.0.1:$Port/_stcore/health" -TimeoutSec 10
Write-Output "http://127.0.0.1:$Port/market_data"
