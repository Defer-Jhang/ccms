[CmdletBinding()]
param(
    [ValidateSet("simulator-extreme", "simulator-stable", "real-mpd-rack21")]
    [string]$Case = "simulator-stable",
    [string]$Python = "",
    [string]$Runner = "",
    [string]$OutputDir = "",
    [int]$CCMSPid = 0,
    [string]$CCSHost = "127.0.0.1",
    [int]$CCSPort = 12345,
    [string]$MPDHost = "127.0.0.1",
    [string]$RemoteModeUri = "",
    [string]$RemoteModeProfile = "",
    [double]$RemoteModeTimeoutSeconds = 30.0,
    [double]$BatteryEntrySettleSeconds = 20.0,
    [int]$BatteryModeCycleCount = 100,
    [int]$StartupConcurrency = 1,
    [double]$StableInterRequestDelaySeconds = 2.0,
    [double]$StableCpuWindowSeconds = 5.0,
    [double]$StableCpuMaxRangePercent = 10.0,
    [double]$StableCpuTimeoutSeconds = 45.0,
    [double]$StableWarmupSeconds = 60.0,
    [double]$SteadyDurationSeconds = 60.0,
    [double]$SteadyQueryIntervalSeconds = 5.0,
    [double]$CommandTimeoutSeconds = 120.0,
    [double]$ExternalReadyWaitSeconds = 180.0,
    [string]$InfluxUrl = "",
    [string]$InfluxOrg = "",
    [string]$InfluxBucket = "",
    [string]$InfluxTokenFile = "",
    [switch]$DryRun
)

<#
.SYNOPSIS
    Run one of the three explicit CCMS 84-rack / Rack-21 MPD test profiles.

.DESCRIPTION
    simulator-extreme:
        PT-84-RAMP-001. 84 racks / 168 tasks using core/simulation/MPD.py.
        By default it reproduces the serialized no-cool-down full-scale ramp-up case.
        Pass -StartupConcurrency 84 to make it a true W2002 burst.

    simulator-stable:
        PT-84-STABLE-001. 84 racks / 168 tasks using core/simulation/MPD.py.
        The next W2002 waits for a stable CPU sample window, followed by the configured
        inter-rack delay and a separate steady workload phase.

    real-mpd-rack21:
        PT-R21-MPD-001. Rack 21 only.
        The script connects RemoteBatteryModeAPI, enters battery mode, sends
        W2002, waits for the physical MPDs on ports 20041/20042,
        then repeats Battery Entry/Exit for BatteryModeCycleCount cycles.
        W2002/TCP connection is checked during the first cycle. MPD.py is not started. Set MPDHost to a
        non-loopback CCMS address reachable by the physical MPDs.

.EXAMPLE
    .\run_ccms_84rack_test_profiles.ps1 -Case simulator-extreme

.EXAMPLE
    .\run_ccms_84rack_test_profiles.ps1 -Case simulator-stable -StableWarmupSeconds 60 -SteadyDurationSeconds 300

.EXAMPLE
    .\run_ccms_84rack_test_profiles.ps1 -Case real-mpd-rack21 -MPDHost 192.168.1.20 -ExternalReadyWaitSeconds 300
#>

$ErrorActionPreference = "Stop"

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
if ([string]::IsNullOrWhiteSpace($Python)) {
    $Python = Join-Path $repoRoot ".venv\Scripts\python.exe"
}
if ([string]::IsNullOrWhiteSpace($Runner)) {
    $Runner = Join-Path $repoRoot "core\simulation\ccms_84rack_test_profiles.py"
}
if ([string]::IsNullOrWhiteSpace($OutputDir)) {
    $OutputDir = Join-Path $repoRoot "artifacts\performance_profiles"
}

$Python = (Resolve-Path -LiteralPath $Python).Path
$Runner = (Resolve-Path -LiteralPath $Runner).Path
$OutputDir = [IO.Path]::GetFullPath($OutputDir)
New-Item -ItemType Directory -Path $OutputDir -Force | Out-Null

if ($CCMSPid -gt 0) {
    Get-Process -Id $CCMSPid -ErrorAction Stop | Out-Null
}

$runId = "{0}_{1}" -f (Get-Date -Format "yyyyMMddTHHmmss"), $Case
$caseDir = Join-Path $OutputDir $runId
New-Item -ItemType Directory -Path $caseDir -Force | Out-Null
$consoleLog = Join-Path $caseDir "console.log"

$arguments = @(
    $Runner,
    "--case", $Case,
    "--ccs-host", $CCSHost,
    "--ccs-port", [string]$CCSPort,
    "--mpd-host", $MPDHost,
    "--remote-mode-timeout-seconds", [string]$RemoteModeTimeoutSeconds,
    "--battery-entry-settle-seconds", [string]$BatteryEntrySettleSeconds,
    "--battery-mode-cycle-count", [string]$BatteryModeCycleCount,
    "--startup-concurrency", [string]$StartupConcurrency,
    "--stable-inter-request-delay-seconds", [string]$StableInterRequestDelaySeconds,
    "--stable-cpu-window-seconds", [string]$StableCpuWindowSeconds,
    "--stable-cpu-max-range-percent", [string]$StableCpuMaxRangePercent,
    "--stable-cpu-timeout-seconds", [string]$StableCpuTimeoutSeconds,
    "--stable-warmup-seconds", [string]$StableWarmupSeconds,
    "--steady-duration-seconds", [string]$SteadyDurationSeconds,
    "--steady-query-interval-seconds", [string]$SteadyQueryIntervalSeconds,
    "--command-timeout-seconds", [string]$CommandTimeoutSeconds,
    "--external-ready-wait-seconds", [string]$ExternalReadyWaitSeconds,
    "--output-dir", $OutputDir,
    "--run-id", $runId
)

if ($CCMSPid -gt 0) {
    $arguments += @("--ccms-pid", [string]$CCMSPid)
}
else {
    $arguments += "--start-ccms"
}
if (-not [string]::IsNullOrWhiteSpace($RemoteModeUri)) {
    $arguments += @("--remote-mode-uri", $RemoteModeUri)
}
if (-not [string]::IsNullOrWhiteSpace($RemoteModeProfile)) {
    if ($RemoteModeProfile -notin @("P1", "P2")) {
        throw "RemoteModeProfile must be P1 or P2."
    }
    $arguments += @("--remote-mode-profile", $RemoteModeProfile)
}
if (-not [string]::IsNullOrWhiteSpace($InfluxUrl)) {
    $arguments += @("--influx-url", $InfluxUrl)
}
if (-not [string]::IsNullOrWhiteSpace($InfluxOrg)) {
    $arguments += @("--influx-org", $InfluxOrg)
}
if (-not [string]::IsNullOrWhiteSpace($InfluxBucket)) {
    $arguments += @("--influx-bucket", $InfluxBucket)
}
if (-not [string]::IsNullOrWhiteSpace($InfluxTokenFile)) {
    $arguments += @("--influx-token-file", (Resolve-Path -LiteralPath $InfluxTokenFile).Path)
}
if ($DryRun) {
    $arguments += "--dry-run"
}

Write-Host "===== CCMS test case: $Case =====" -ForegroundColor Cyan
Write-Host "Evidence directory: $caseDir"
Write-Host "Console log: $consoleLog"
if ($Case -eq "real-mpd-rack21") {
    if ($MPDHost -in @("127.0.0.1", "localhost", "::1")) {
        throw "For real-mpd-rack21, set -MPDHost to a non-loopback CCMS IP reachable by the MPDs."
    }
    Write-Host "RemoteBatteryModeAPI will connect, enter battery mode, and exit after the Rack 21 MPD check." -ForegroundColor Yellow
    Write-Host "MPD.py will NOT be started. Physical MPDs must connect to ports 20041 and 20042." -ForegroundColor Yellow
}

$previousErrorActionPreference = $ErrorActionPreference
$ErrorActionPreference = "Continue"
try {
    & $Python @arguments 2>&1 | Tee-Object -FilePath $consoleLog
    $exitCode = $LASTEXITCODE
}
finally {
    $ErrorActionPreference = $previousErrorActionPreference
}

if ($exitCode -eq 0) {
    Write-Host "PASS: $caseDir" -ForegroundColor Green
}
elseif ($exitCode -eq 3 -and $Case -eq "real-mpd-rack21") {
    Write-Warning "External MPDs did not become ready. The report is still available at $caseDir."
}
else {
    throw "$Case failed with exit code $exitCode. See $caseDir"
}

Write-Host "Report: $(Join-Path $caseDir 'report.md')"
exit $exitCode
