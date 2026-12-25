$ErrorActionPreference = "SilentlyContinue"
$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$PidFile = Join-Path $ProjectRoot "Logs\service.pid"
$Config = Get-Content (Join-Path $ProjectRoot "Config\config.json") -Raw | ConvertFrom-Json
$Port = if ($Config.api.port) { [int]$Config.api.port } else { 8000 }

if (Test-Path $PidFile) {
    $ServicePid = [int](Get-Content $PidFile | Select-Object -First 1)
    $Proc = Get-Process -Id $ServicePid -ErrorAction SilentlyContinue
    if ($Proc) {
        Write-Output "Process: RUNNING (PID $ServicePid)"
    } else {
        Write-Output "Process: STOPPED (stale PID $ServicePid)"
    }
} else {
    Write-Output "Process: STOPPED (no PID file)"
}

try {
    $Status = Invoke-RestMethod -Uri "http://127.0.0.1:$Port/api/v1/pipeline/status" -TimeoutSec 3
    Write-Output ($Status | ConvertTo-Json -Depth 5)
} catch {
    Write-Output "API: unreachable on http://127.0.0.1:$Port"
}
