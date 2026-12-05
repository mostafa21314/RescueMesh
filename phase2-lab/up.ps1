<#
.SYNOPSIS
  Start this PC's RescueMesh Phase 1 + Phase 2 lab agent with ONE argument (1..6).
  PC 1..3 = servers (10.26.210.62..64), PC 4..6 = clients (10.26.210.65..67).
.EXAMPLE
  .\phase2-lab\up.ps1 4
  .\phase2-lab\up.ps1 4 -Pull -Build -StartCampaign -Hours 5
#>
param(
    [Parameter(Mandatory=$true, Position=0)]
    [ValidateRange(1, 6)]
    [int]$Pc,
    [switch]$Pull,
    [switch]$Build,
    [switch]$Local,
    [switch]$StartCampaign,
    [double]$Hours = 5.0
)

$ErrorActionPreference = 'Stop'
$Root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$Lab = if ($Local) { Join-Path $PSScriptRoot 'lab.local.json' } else { Join-Path $PSScriptRoot 'lab.zerotier.json' }

Push-Location $Root
try {
    if ($Pull) {
        Write-Host "[PC $Pc] Pulling latest changes..."
        git pull --ff-only
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    }

    $needBuild = $Build `
        -or -not (Test-Path (Join-Path $Root 'target\release\cloud-node.exe')) `
        -or -not (Test-Path (Join-Path $Root 'target\release\client.exe')) `
        -or -not (Test-Path (Join-Path $Root 'target\release\rescuemesh.exe'))

    if ($needBuild) {
        Write-Host "[PC $Pc] Building release binaries (cloud-node, client, rescuemesh)..."
        cargo build --release --bin cloud-node --bin client --bin rescuemesh
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    }

    $pyArgs = @((Join-Path $PSScriptRoot 'agent.py'), '--pc', "$Pc", '--lab', $Lab)
    if ($StartCampaign) {
        $pyArgs += @('--start-campaign', '--hours', "$Hours")
    }
    Write-Host "[PC $Pc] Starting RescueMesh Phase 2 Lab Agent..."
    & python @pyArgs
} finally {
    Pop-Location
}
