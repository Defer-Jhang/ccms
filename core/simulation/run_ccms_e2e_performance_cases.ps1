[CmdletBinding()]
param(
    [string]$Python = "",
    [string]$Runner = "",
    [string]$OutputDir = "",
    [string]$InfluxUrl = "http://localhost:8086",
    [string]$InfluxOrg = "delta",
    [string]$InfluxBucket = "StoreHouseMeasData",
    [string]$InfluxToken = "",
    [string]$InfluxTokenFile = "",
    [string]$CCSHost = "127.0.0.1",
    [int]$CCSPort = 12345,
    [string]$MPDHost = "127.0.0.1",
    [int]$FormalDurationSeconds = 1800,
    [int]$FormalWarmupSeconds = 600,
    [int]$W2003IntervalSeconds = 60,
    [int]$W2004IntervalSeconds = 5,
    [int]$AlarmIntervalSeconds = 30,
    [int]$AlarmsPerRun = 1,
    [int]$SmokeDurationSeconds = 60,
    [int]$SmokeWarmupSeconds = 10,
    [int]$SmokeW2003IntervalSeconds = 15,
    [int]$CCMSPid = 0,
    [switch]$SmokeFirst,
    [switch]$SkipBaseline,
    [switch]$SkipFullScale,
    [switch]$DryRun
)

<#
.SYNOPSIS
    Run the real CCMS E2E baseline and full-scale performance cases.

.DESCRIPTION
    The script invokes ccms_e2e_performance_test.py synchronously.  Each case
    gets a unique evidence directory containing summary.json, report.md,
    samples.csv, ccs_frames.jsonl, host_metrics.csv, ccms_process.log, and
    console.log.

    By default the runner starts and stops a CCMS child process for each case.
    Pass -CCMSPid to test an already-running CCMS process instead.  Do not use
    -CCMSPid together with a manually started CCMS child for the same CCS port.

    The runner uses the existing influxdb_mgr.py default token when no token
    parameter or environment override is supplied.  The token is never echoed.

    The full-scale profile records PT-84-SUSTAINED-001 and
    PT-84-MIXED-001. Each Rack receives one W2002 because CCMS rejects another
    W2002 while its task is active. Later Rack starts overlap DATA writes from
    earlier Racks; W2003, W1001, W2004, and DATA then run during the full-scale
    measurement window.

.EXAMPLE
    .\run_ccms_e2e_performance_cases.ps1 -SmokeFirst

.EXAMPLE
    .\run_ccms_e2e_performance_cases.ps1 -InfluxBucket StoreHouseMeasData

.EXAMPLE
    .\run_ccms_e2e_performance_cases.ps1 -CCMSPid 24852 -SkipBaseline
##>

$ErrorActionPreference = "Stop"

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
if ([string]::IsNullOrWhiteSpace($Python)) {
    $Python = Join-Path $repoRoot ".venv\Scripts\python.exe"
}
if ([string]::IsNullOrWhiteSpace($Runner)) {
    $Runner = Join-Path $repoRoot "core\simulation\ccms_e2e_performance_test.py"
}
if ([string]::IsNullOrWhiteSpace($OutputDir)) {
    $OutputDir = Join-Path $repoRoot "artifacts\performance"
}
if ([string]::IsNullOrWhiteSpace($MPDHost)) {
    $MPDHost = "127.0.0.1"
}

$Python = (Resolve-Path -LiteralPath $Python).Path
$Runner = (Resolve-Path -LiteralPath $Runner).Path
$OutputDir = [IO.Path]::GetFullPath($OutputDir)

if (-not (Test-Path -LiteralPath $Python)) {
    throw "Python executable not found: $Python"
}
if (-not (Test-Path -LiteralPath $Runner)) {
    throw "CCMS E2E runner not found: $Runner"
}
New-Item -ItemType Directory -Path $OutputDir -Force | Out-Null

if ($FormalDurationSeconds -le 0 -or $FormalWarmupSeconds -lt 0) {
    throw "Formal duration must be positive and formal warmup must not be negative."
}
if ($SmokeDurationSeconds -le 0 -or $SmokeWarmupSeconds -lt 0) {
    throw "Smoke duration must be positive and smoke warmup must not be negative."
}
if ($W2003IntervalSeconds -le 0 -or $W2004IntervalSeconds -le 0 -or $AlarmIntervalSeconds -le 0) {
    throw "Workload intervals must be greater than zero."
}
if ($CCSPort -le 0 -or $CCSPort -gt 65535) {
    throw "CCS port must be between 1 and 65535."
}
if ($SmokeW2003IntervalSeconds -le 0 -or $AlarmsPerRun -lt 0) {
    throw "Smoke W2003 interval must be positive and alarms per run must not be negative."
}
if ($SkipBaseline -and $SkipFullScale -and -not $SmokeFirst) {
    throw "Both formal cases are skipped. Remove one skip switch or use -SmokeFirst."
}

if (-not [string]::IsNullOrWhiteSpace($InfluxToken)) {
    $env:CCMS_INFLUXDB_TOKEN = $InfluxToken
}
$env:CCMS_INFLUXDB_URL = $InfluxUrl
$env:CCMS_INFLUXDB_ORG = $InfluxOrg
$env:CCMS_INFLUXDB_BUCKET = $InfluxBucket

$tokenFilePath = ""
if (-not [string]::IsNullOrWhiteSpace($InfluxTokenFile)) {
    if (-not (Test-Path -LiteralPath $InfluxTokenFile)) {
        throw "Influx token file not found: $InfluxTokenFile"
    }
    $tokenFilePath = (Resolve-Path -LiteralPath $InfluxTokenFile).Path
}

$modeArguments = @()
if ($CCMSPid -gt 0) {
    try {
        $ccmsProcess = Get-Process -Id $CCMSPid -ErrorAction Stop
    }
    catch {
        throw "CCMS PID $CCMSPid is not running."
    }
    $modeArguments = @("--ccms-pid", [string]$CCMSPid)
    Write-Host ("Using existing CCMS PID {0} ({1})." -f $CCMSPid, $ccmsProcess.ProcessName) -ForegroundColor Yellow
}
else {
    $modeArguments = @("--start-ccms")
    Write-Host "Each case will start a real CCMS child process." -ForegroundColor Yellow
}

function Invoke-E2ECase {
    param(
        [Parameter(Mandatory = $true)]
        [ValidateSet("baseline", "full-scale")]
        [string]$Profile,

        [Parameter(Mandatory = $true)]
        [int]$DurationSeconds,

        [Parameter(Mandatory = $true)]
        [int]$WarmupSeconds,

        [Parameter(Mandatory = $true)]
        [int]$SettingsIntervalSeconds,

        [Parameter(Mandatory = $true)]
        [string]$CaseLabel
    )

    $runId = "{0}_{1}" -f (Get-Date -Format "yyyyMMddTHHmmss"), $CaseLabel
    $caseDir = Join-Path $OutputDir $runId
    New-Item -ItemType Directory -Path $caseDir -Force | Out-Null
    $consoleLog = Join-Path $caseDir "console.log"

    $arguments = @(
        $Runner,
        $modeArguments,
        "--profile", $Profile,
        "--ccs-host", $CCSHost,
        "--ccs-port", [string]$CCSPort,
        "--mpd-host", $MPDHost,
        "--duration-seconds", [string]$DurationSeconds,
        "--warmup-seconds", [string]$WarmupSeconds,
        "--measurement-rate-hz", "1",
        "--meas-write-interval", "1",
        "--w2003-interval-seconds", [string]$SettingsIntervalSeconds,
        "--w2004-interval-seconds", [string]$W2004IntervalSeconds,
        "--alarms-per-run", [string]$AlarmsPerRun,
        "--alarm-interval-seconds", [string]$AlarmIntervalSeconds,
        "--influx-url", $InfluxUrl,
        "--influx-org", $InfluxOrg,
        "--influx-bucket", $InfluxBucket,
        "--output-dir", $OutputDir,
        "--run-id", $runId
    )

    if (-not [string]::IsNullOrWhiteSpace($tokenFilePath)) {
        $arguments += @("--influx-token-file", $tokenFilePath)
    }
    if ($DryRun) {
        $arguments += "--dry-run"
    }

    Write-Host ""
    Write-Host ("===== {0} : {1} =====" -f $Profile, $CaseLabel) -ForegroundColor Cyan
    Write-Host ("Evidence directory: {0}" -f $caseDir)
    Write-Host ("Console log: {0}" -f $consoleLog)

    & $Python @arguments 2>&1 | Tee-Object -FilePath $consoleLog
    $exitCode = $LASTEXITCODE
    if ($exitCode -ne 0) {
        throw "$Profile case failed with exit code $exitCode. See $caseDir"
    }

    Write-Host ("Completed: {0}" -f $caseDir) -ForegroundColor Green
}

if ($SmokeFirst) {
    Invoke-E2ECase `
        -Profile baseline `
        -DurationSeconds $SmokeDurationSeconds `
        -WarmupSeconds $SmokeWarmupSeconds `
        -SettingsIntervalSeconds $SmokeW2003IntervalSeconds `
        -CaseLabel "baseline_smoke"
}

if (-not $SkipBaseline) {
    Invoke-E2ECase `
        -Profile baseline `
        -DurationSeconds $FormalDurationSeconds `
        -WarmupSeconds $FormalWarmupSeconds `
        -SettingsIntervalSeconds $W2003IntervalSeconds `
        -CaseLabel "baseline_formal"
}

if (-not $SkipFullScale) {
    Invoke-E2ECase `
        -Profile full-scale `
        -DurationSeconds $FormalDurationSeconds `
        -WarmupSeconds $FormalWarmupSeconds `
        -SettingsIntervalSeconds $W2003IntervalSeconds `
        -CaseLabel "full_scale_formal"
}

Write-Host ""
Write-Host "All requested CCMS E2E performance cases completed." -ForegroundColor Green
