param(
    [string]$Path,
    [string]$Pfx,
    [string]$Password,
    [string]$Thumbprint,
    [string]$TimestampUrl = "http://timestamp.digicert.com"
)

$ErrorActionPreference = "Stop"

if (-not $Path) {
    throw "provide -Path to the file to sign"
}

$signtool = Get-ChildItem "$env:ProgramFiles(x86)\Windows Kits\10\bin" -Recurse -Filter signtool.exe -ErrorAction SilentlyContinue |
    Where-Object { $_.FullName -match "x64" } |
    Select-Object -First 1

if (-not $signtool) {
    throw "signtool.exe not found; install the Windows SDK signing tools"
}

if (-not $Pfx -and -not $Thumbprint) {
    Write-Host "No certificate supplied; file remains unsigned."
    Write-Host "Pass -Pfx <file> -Password <pwd> or -Thumbprint <sha1> to sign."
    exit 0
}

$arguments = @("sign", "/fd", "SHA256", "/td", "SHA256", "/tr", $TimestampUrl)
if ($Pfx) {
    $arguments += @("/f", $Pfx, "/p", $Password)
} else {
    $arguments += @("/sha1", $Thumbprint)
}
$arguments += $Path

& $signtool.FullName @arguments
if ($LASTEXITCODE -ne 0) {
    throw "signtool failed with exit code $LASTEXITCODE"
}
Write-Host "Signed $Path"
