# Builds a portable Windows package for the OCN compute CLI.
#
#   .\scripts\package.ps1
#   .\scripts\package.ps1 -Output dist
#
# The package is a zip with the binary, README, LICENSE and a short quickstart.
# It is intentionally not an installer: identity, pairing and directory layout are
# still changing while the fabric and scheduler milestones are in progress.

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
    New-Item -ItemType Directory -Force -Path $stage | Out-Null

    Copy-Item target\release\ocn-compute.exe $stage
    Copy-Item README.md $stage
    Copy-Item LICENSE $stage

    $quickstart = @"
OCN compute CLI (portable build)

1. Set a pairing token (same value on both machines):
   `$env:OCN_PAIRING_TOKEN = "<strong-random-token>"

2. On the compute provider:
   .\ocn-compute.exe server --node-id compute-b-01 --listen 0.0.0.0:9100

3. On the consumer (first run pairs the provider):
   .\ocn-compute.exe client --server <provider-ip>:9100 --server-node-id compute-b-01 `
     --server-fingerprint <64-hex-from-ready-line> --label dual-device

See README.md for discovery, queues, sharding and limitations.
"@
    Set-Content -Path (Join-Path $stage "QUICKSTART.txt") -Value $quickstart -Encoding utf8

    $zip = Join-Path $Output "$name.zip"
    Compress-Archive -Path (Join-Path $stage "*") -DestinationPath $zip -Force
    Write-Host "package: $zip"
}
finally {
    Pop-Location
}
