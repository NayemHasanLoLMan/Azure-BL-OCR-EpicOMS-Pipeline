param(
    [switch]$NoWait
)

$ErrorActionPreference = "Stop"
$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$PythonW = Join-Path $ProjectRoot ".venv\Scripts\pythonw.exe"
$PythonExe = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
$Entrypoint = Join-Path $ProjectRoot "run_api.py"
$LogsDir = Join-Path $ProjectRoot "Logs"
$PidFile = Join-Path $LogsDir "service.pid"
$StdOutLog = Join-Path $LogsDir "service_stdout.log"
$StdErrLog = Join-Path $LogsDir "service_stderr.log"

$Config = Get-Content (Join-Path $ProjectRoot "Config\config.json") -Raw | ConvertFrom-Json
$Port = if ($Config.api.port) { [int]$Config.api.port } else { 8000 }
$HealthUrl = "http://127.0.0.1:$Port/api/v1/health"

New-Item -ItemType Directory -Path $LogsDir -Force | Out-Null

# Prevent duplicate background instances
if (Test-Path $PidFile) {
    $ExistingPid = (Get-Content $PidFile -ErrorAction SilentlyContinue | Select-Object -First 1)
    if ($ExistingPid -and (Get-Process -Id ([int]$ExistingPid) -ErrorAction SilentlyContinue)) {
        Write-Output "Pipeline service is already running (PID $ExistingPid). Health: $HealthUrl"
        exit 0
    }
    Remove-Item $PidFile -Force -ErrorAction SilentlyContinue
}

$Runner = if (Test-Path $PythonW) { $PythonW } else { $PythonExe }
if (-not (Test-Path $Runner)) {
    throw "Virtual environment Python not found at $Runner"
}

$Proc = Start-Process `
    -FilePath $Runner `
    -ArgumentList "`"$Entrypoint`"" `
    -WorkingDirectory $ProjectRoot `
    -WindowStyle Hidden `
    -RedirectStandardOutput $StdOutLog `
    -RedirectStandardError $StdErrLog `
    -PassThru

Set-Content -Path $PidFile -Value $Proc.Id -Encoding ASCII
Write-Output "Started Azure BL OCR Pipeline in background (PID $($Proc.Id))."

if ($NoWait) {
    exit 0
}

for ($i = 0; $i -lt 30; $i++) {
    Start-Sleep -Milliseconds 500
    try {
        $Health = Invoke-RestMethod -Uri $HealthUrl -TimeoutSec 2
        Write-Output "Ready: state=$($Health.pipeline_state) | epicoms_mode=$($Health.epicoms_mode) | URL=http://127.0.0.1:$Port/docs"
        exit 0
    } catch {
        if ($Proc.HasExited) {
            Write-Error "Service exited early (code $($Proc.ExitCode)). Check $StdErrLog"
            exit 1
        }
    }
}

Write-Warning "Process started (PID $($Proc.Id)) but $HealthUrl did not respond within 15s. Check $StdErrLog"
exit 1
