param(
    [string]$InstallDir = "$env:LOCALAPPDATA\OCN\bin",
    [string]$AddToPath = "yes"
)

$ErrorActionPreference = "Stop"
$source = $PSScriptRoot
$exe = Join-Path $PSScriptRoot "ocn-compute.exe"
if (-not (Test-Path $exe)) {
    $source = Split-Path -Parent $PSScriptRoot
    $exe = Join-Path $source "ocn-compute.exe"
}
if (-not (Test-Path $exe)) {
    throw "ocn-compute.exe not found next to install.ps1 or in its parent directory"
}

New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null
$targetExe = Join-Path $InstallDir "ocn-compute.exe"
Copy-Item $exe $targetExe -Force

foreach ($name in "README.md", "LICENSE", "QUICKSTART.md") {
    $candidate = Join-Path $source $name
    if (Test-Path $candidate) {
        Copy-Item $candidate $InstallDir -Force
    }
}
foreach ($name in "uninstall.ps1", "ocn-ui.ps1") {
    $candidate = Join-Path $source $name
    if (Test-Path $candidate) {
        Copy-Item $candidate $InstallDir -Force
    }
}

if ($AddToPath -ne "no") {
    $userPath = [Environment]::GetEnvironmentVariable("Path", "User")
    $entries = @()
    if ($userPath) { $entries = $userPath.Split(";") | Where-Object { $_ } }
    if ($entries -notcontains $InstallDir) {
        $newPath = (@($entries) + $InstallDir) -join ";"
        [Environment]::SetEnvironmentVariable("Path", $newPath, "User")
        Write-Host "Added $InstallDir to the user PATH (open a new terminal to use it)."
    }
}

$uninstallKey = "HKCU:\Software\Microsoft\Windows\CurrentVersion\Uninstall\OCN"
New-Item -Path $uninstallKey -Force | Out-Null
Set-ItemProperty -Path $uninstallKey -Name DisplayName -Value "OpenCompute Network Node"
Set-ItemProperty -Path $uninstallKey -Name DisplayVersion -Value "0.1.3"
Set-ItemProperty -Path $uninstallKey -Name Publisher -Value "OCN contributors"
Set-ItemProperty -Path $uninstallKey -Name InstallLocation -Value $InstallDir
Set-ItemProperty -Path $uninstallKey -Name UninstallString `
    -Value "powershell -NoProfile -ExecutionPolicy Bypass -File `"$InstallDir\uninstall.ps1`" -InstallDir `"$InstallDir`""

Write-Host "OCN installed to $InstallDir"
Write-Host "Try: ocn-compute probe"
