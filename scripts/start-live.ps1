# Launch a short, isolated producer session. Neither changes Kafka nor appends historical rows.
[CmdletBinding()]
param(
    [ValidateRange(1,480)][int]$Minutes = 480,
    [switch]$Stop
)
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$py = Join-Path $root ".venv-it\Scripts\python.exe"
$script = Join-Path $root "platform\ingest\live_market.py"
$folder = if ($env:FINOBS_LIVE_DIR) { $env:FINOBS_LIVE_DIR } else { "D:\ki1\Big Data\finobs-experiments\live" }
$state = Join-Path $folder "market.json"
if ($Stop) {
    & $py $script --stop
    if ($LASTEXITCODE) { throw "Cannot signal the live producer" }
    return
}
$worker = Start-Process -FilePath $py -WorkingDirectory $root -WindowStyle Hidden -PassThru `
    -ArgumentList @("-B", "-u", "platform/ingest/live_market.py", "--minutes", $Minutes)
for ($i=0; $i -lt 60; $i++) {
    Start-Sleep -Milliseconds 500
    if ($worker.HasExited -and $worker.ExitCode -ne 0) {
        throw "Live producer stopped. Check the Python environment, output path and metrics port 18094."
    }
    if (Test-Path -LiteralPath $state) {
        $status = Get-Content -LiteralPath $state -Encoding UTF8 -Raw | ConvertFrom-Json
        $age = [DateTimeOffset]::UtcNow - [DateTimeOffset]$status.updated_at
        if ($status.running -and $age.TotalSeconds -lt 10 -and $status.items.Count -eq 40) {
            Write-Output "FinObs live producer running until $($status.expires_at). Metrics http://127.0.0.1:18094/metrics"
            return
        }
    }
}
throw "Live producer has not published a fresh snapshot within 30 seconds."
