param(
    [string]$InstallDir = "$env:LOCALAPPDATA\OCN\bin"
)

$ErrorActionPreference = "SilentlyContinue"

$userPath = [Environment]::GetEnvironmentVariable("Path", "User")
if ($userPath) {
    $entries = $userPath.Split(";") | Where-Object { $_ -and $_ -ne $InstallDir }
    [Environment]::SetEnvironmentVariable("Path", ($entries -join ";"), "User")
}

Remove-Item "HKCU:\Software\Microsoft\Windows\CurrentVersion\Uninstall\OCN" -Recurse -Force
Remove-Item $InstallDir -Recurse -Force

Write-Host "OCN removed from $InstallDir"
