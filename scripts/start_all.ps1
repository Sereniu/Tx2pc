# Start 1 coordinator + 2 participants (data under -DataDir, default "data")
# Usage: powershell -ExecutionPolicy Bypass -File scripts/start_all.ps1 [-DataDir data]
# NOTE: keep this file ASCII-only (Windows PowerShell 5.1 reads BOM-less UTF-8 as ANSI)
param([string]$DataDir = "data")

$root = Split-Path -Parent $PSScriptRoot
$dd = Join-Path $root $DataDir
$pids = @()

function Start-Node($args_, $tag) {
    $out = Join-Path $dd "$tag.out"
    $err = Join-Path $dd "$tag.err"
    $p = Start-Process -FilePath "python" -ArgumentList $args_ `
        -WorkingDirectory $root -RedirectStandardOutput $out `
        -RedirectStandardError $err -PassThru -WindowStyle Hidden
    return $p.Id
}

foreach ($n in @("p1", "p2", "coord")) {
    New-Item -ItemType Directory -Force -Path (Join-Path $dd $n) | Out-Null
}
# initial balances are created by participant itself (--init), never overwritten

$pids += Start-Node @("participant.py", "--id", "p1", "--port", "19001",
    "--datadir", (Join-Path $dd "p1"), "--init", "A=100") "p1"
$pids += Start-Node @("participant.py", "--id", "p2", "--port", "19002",
    "--datadir", (Join-Path $dd "p2"), "--init", "B=100") "p2"
$pids += Start-Node @("coordinator.py", "--port", "19000",
    "--datadir", (Join-Path $dd "coord"),
    "--participants", "p1:19001,p2:19002") "coord"

Set-Content -Path (Join-Path $dd "pids.txt") -Value ($pids -join "`n")
Start-Sleep -Seconds 2
Write-Host "started: coordinator 19000, participants 19001/19002; pids in $dd\pids.txt"
Write-Host 'submit example:'
Write-Host '  python main.py --tx 1 --ops "p1:A-50;p2:B+50"'
