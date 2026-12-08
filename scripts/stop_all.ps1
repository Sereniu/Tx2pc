# Stop all nodes listed in pids.txt
# Usage: powershell -ExecutionPolicy Bypass -File scripts/stop_all.ps1 [-DataDir data]
# NOTE: keep this file ASCII-only (Windows PowerShell 5.1 reads BOM-less UTF-8 as ANSI)
param([string]$DataDir = "data")

$root = Split-Path -Parent $PSScriptRoot
$f = Join-Path $root (Join-Path $DataDir "pids.txt")
if (-not (Test-Path $f)) { Write-Host "pid file not found: $f"; exit 0 }
foreach ($id in (Get-Content $f)) {
    if ($id -match '^\d+$') { Stop-Process -Id $id -Force -ErrorAction SilentlyContinue }
}
Remove-Item $f -Force -ErrorAction SilentlyContinue
Write-Host "all nodes stopped"
