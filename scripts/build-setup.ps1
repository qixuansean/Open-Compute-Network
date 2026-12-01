# Builds a single-file Windows setup EXE (WinForms wizard + embedded payload).
#
#   .\scripts\build-setup.ps1
#   .\scripts\build-setup.ps1 -Version 0.1.3
#
# The EXE extracts its payload to %TEMP%, runs install.ps1 (per-user install into
# %LOCALAPPDATA%\OCN\bin) and removes the temporary files. `/S` runs it silently.

param(
    [string]$Version = "0.1.3",
    [string]$Output = "dist"
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Push-Location $root
try {
    cargo build --release -p ocn-node --bin ocn-compute
    if ($LASTEXITCODE -ne 0) { throw "cargo build failed" }

    $stage = Join-Path $root "target\setup-stage"
    Remove-Item $stage -Recurse -Force -ErrorAction SilentlyContinue
    New-Item -ItemType Directory -Force -Path $stage | Out-Null

    Copy-Item "target\release\ocn-compute.exe" $stage
    Copy-Item README.md, LICENSE $stage
    Copy-Item scripts\install.ps1, scripts\uninstall.ps1, scripts\sign.ps1, scripts\ocn-ui.ps1 $stage

    $payload = Join-Path $root "target\ocn-payload.zip"
    Remove-Item $payload -Force -ErrorAction SilentlyContinue
    Compress-Archive -Path (Join-Path $stage "*") -DestinationPath $payload -Force

    New-Item -ItemType Directory -Force -Path $Output | Out-Null
    $exe = Join-Path $root "$Output\OCN-Setup-$Version.exe"

    $csc = Join-Path $env:WINDIR "Microsoft.NET\Framework64\v4.0.30319\csc.exe"
    if (-not (Test-Path $csc)) {
        $csc = Join-Path $env:WINDIR "Microsoft.NET\Framework\v4.0.30319\csc.exe"
    }
    $framework = Split-Path -Parent $csc

    & $csc /nologo /target:winexe /optimize+ /out:$exe `
        /resource:"$payload,OCN.payload.zip" `
        /r:"$framework\System.IO.Compression.dll" `
        /r:"$framework\System.IO.Compression.FileSystem.dll" `
        /r:"$framework\System.Windows.Forms.dll" `
        /r:"$framework\System.Drawing.dll" `
        installer\Setup.cs
    if ($LASTEXITCODE -ne 0) { throw "csc failed" }

    Write-Host "setup exe: $exe"
}
finally {
    Pop-Location
}
