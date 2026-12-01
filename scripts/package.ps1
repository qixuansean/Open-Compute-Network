# Builds the portable package and the per-user setup package for the OCN CLI.
#
#   .\scripts\package.ps1
#   .\scripts\package.ps1 -Output dist
#
# The portable zip is unpack-and-run. The setup zip contains `install.ps1`, which copies
# the binary under %LOCALAPPDATA%\OCN\bin, adds it to the user PATH and registers an
# uninstall entry. A signed MSI is not produced because no WiX/Inno toolchain or code
# signing certificate is present on this machine; `scripts/sign.ps1` wires signtool for
# when a certificate exists.

param(
    [string]$Output = "dist"
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot

Push-Location $root
try {
    cargo build --release -p ocn-node --bin ocn-compute
    if ($LASTEXITCODE -ne 0) { throw "cargo build failed" }

    $stamp = Get-Date -Format "yyyyMMdd-HHmm"
    $name = "ocn-compute-$stamp-win-x64"
    $stage = Join-Path $Output $name
    $setupStage = Join-Path $Output "$name-setup"
    New-Item -ItemType Directory -Force -Path $stage | Out-Null
    New-Item -ItemType Directory -Force -Path $setupStage | Out-Null

    $exe = "target\release\ocn-compute.exe"
    Copy-Item $exe $stage
    Copy-Item README.md $stage
    Copy-Item LICENSE $stage

    $quickstart = @"
OCN compute CLI

1. Set a pairing token (same value on both machines):
   `$env:OCN_PAIRING_TOKEN = "<strong-random-token>"

2. On the compute provider:
   .\ocn-compute.exe server --node-id compute-b-01 --listen 0.0.0.0:9100

3. On the consumer (first run pairs the provider):
   .\ocn-compute.exe client --server <provider-ip>:9100 --server-node-id compute-b-01 `
     --server-fingerprint <64-hex-from-ready-line> --label dual-device

Run `.\ocn-compute.exe probe` to print CPU/memory/GPU.
See README.md for discovery, queues, sharding, audit and game SDK.
"@
    Set-Content -Path (Join-Path $stage "QUICKSTART.txt") -Value $quickstart -Encoding utf8

    $zip = Join-Path $Output "$name.zip"
    Compress-Archive -Path (Join-Path $stage "*") -DestinationPath $zip -Force
    Write-Host "portable: $zip"

    Copy-Item $exe $setupStage
    Copy-Item README.md $setupStage
    Copy-Item LICENSE $setupStage
    Copy-Item (Join-Path $stage "QUICKSTART.txt") $setupStage
    Copy-Item scripts\install.ps1 $setupStage
    Copy-Item scripts\uninstall.ps1 $setupStage
    Copy-Item scripts\sign.ps1 $setupStage

    $setupZip = Join-Path $Output "$name-setup.zip"
    Compress-Archive -Path (Join-Path $setupStage "*") -DestinationPath $setupZip -Force
    Write-Host "setup: $setupZip"
}
finally {
    Pop-Location
}
