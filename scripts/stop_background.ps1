$ErrorActionPreference = "SilentlyContinue"
$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$PidFile = Join-Path $ProjectRoot "Logs\service.pid"
$Config = Get-Content (Join-Path $ProjectRoot "Config\config.json") -Raw | ConvertFrom-Json
$Port = if ($Config.api.port) { [int]$Config.api.port } else { 8000 }

# Ask the pipeline to stop watcher, workers, and Edge session cleanly first
try {
    Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:$Port/api/v1/pipeline/stop" -TimeoutSec 5 | Out-Null
    Write-Output "Sent graceful pipeline stop signal."
} catch {}

if (Test-Path $PidFile) {
    $ServicePid = [int](Get-Content $PidFile | Select-Object -First 1)
    if ($ServicePid -and (Get-Process -Id $ServicePid -ErrorAction SilentlyContinue)) {
        Stop-Process -Id $ServicePid -Force
        Write-Output "Stopped background service (PID $ServicePid)."
    } else {
        Write-Output "Recorded PID $ServicePid was not running."
    }
    Remove-Item $PidFile -Force -ErrorAction SilentlyContinue
} else {
    Write-Output "No service.pid found; service is not running."
}
