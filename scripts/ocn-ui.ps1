param(
    [string]$Queue = "$env:LOCALAPPDATA\OCN\queue.json",
    [string]$IdentityDir = "$env:LOCALAPPDATA\OCN\identity",
    [string]$Bind = "127.0.0.1:9090",
    [string]$ApiToken = "",
    [string]$Token = "",
    [switch]$NoBrowser
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$exe = Join-Path $root "target\release\ocn-compute.exe"
if (-not (Test-Path $exe)) {
    $exe = Join-Path $root "target\debug\ocn-compute.exe"
}
if (-not (Test-Path $exe)) {
    $exe = Join-Path $root "ocn-compute.exe"
}
if (-not (Test-Path $exe)) {
    throw "ocn-compute.exe not found"
}

if ($Token) { $env:OCN_PAIRING_TOKEN = $Token }
if (-not $env:OCN_PAIRING_TOKEN) {
    throw "set OCN_PAIRING_TOKEN or pass -Token <pairing-token>"
}

$arguments = @(
    "coordinator",
    "--queue", $Queue,
    "--identity-dir", $IdentityDir,
    "--api-bind", $Bind,
    "--interval-secs", "3"
)
if ($ApiToken) { $arguments += @("--api-token", $ApiToken) }

$url = "http://$Bind/"
Write-Host "Starting OCN console at $url"
$outLog = Join-Path $env:TEMP "ocn-ui-out.log"
$errLog = Join-Path $env:TEMP "ocn-ui-err.log"
Start-Process -FilePath $exe -ArgumentList $arguments -WindowStyle Hidden `
    -RedirectStandardOutput $outLog -RedirectStandardError $errLog
Start-Sleep -Seconds 2
if (-not $NoBrowser) { Start-Process $url }
Write-Host "Coordinator started; log: $outLog"
