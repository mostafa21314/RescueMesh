<#
.SYNOPSIS
  Manage all 6 ZeroTier PCs over SSH from ONE Windows PC (PowerShell 5.1+).
  PC 1..3 = 10.26.210.62..64 (servers), PC 4..6 = 10.26.210.65..67 (clients).
.EXAMPLE
  .\phase2-lab\fleet.ps1 deploy -User ubuntu -RemoteDir "~/RescueMesh"
  .\phase2-lab\fleet.ps1 start  -User ubuntu -RemoteDir "~/RescueMesh" -Controller 4 -Hours 5
  .\phase2-lab\fleet.ps1 status
  .\phase2-lab\fleet.ps1 stop   -User ubuntu
#>
param(
    [Parameter(Mandatory=$true, Position=0)]
    [ValidateSet('deploy', 'start', 'stop', 'status')]
    [string]$Command,
    [string]$User = $env:USERNAME,
    [string]$RemoteDir = '~/RescueMesh',
    [int]$Controller = 0,
    [double]$Hours = 5.0
)

$IPs = @{
    1 = '10.26.210.62'
    2 = '10.26.210.63'
    3 = '10.26.210.64'
    4 = '10.26.210.65'
    5 = '10.26.210.66'
    6 = '10.26.210.67'
}
$SshOpts = @('-o', 'ConnectTimeout=5', '-o', 'StrictHostKeyChecking=accept-new', '-o', 'BatchMode=yes')

switch ($Command) {
    'deploy' {
        foreach ($pc in 1..6) {
            $target = "$User@$($IPs[$pc])"
            Write-Host "[PC $pc $($IPs[$pc])] git pull + cargo build --release ..."
            & ssh @SshOpts $target "export PATH=`$HOME/.cargo/bin:`$PATH; cd $RemoteDir && git pull --ff-only && cargo build --release --bin cloud-node --bin client --bin rescuemesh"
            if ($LASTEXITCODE -ne 0) { Write-Warning "[PC $pc] failed or unreachable (continuing)" }
        }
    }
    'start' {
        foreach ($pc in 1..6) {
            $target = "$User@$($IPs[$pc])"
            $extra = if ($Controller -eq $pc) { "--start-campaign --hours $Hours" } else { "" }
            Write-Host "[PC $pc $($IPs[$pc])] starting agent $extra ..."
            & ssh @SshOpts $target "cd $RemoteDir || exit 1; mkdir -p phase2-lab/run/pc$pc; if [ -f phase2-lab/run/pc$pc/agent.pid ]; then kill `$(cat phase2-lab/run/pc$pc/agent.pid) 2>/dev/null || true; sleep 0.2; fi; nohup python3 phase2-lab/agent.py --pc $pc --lab phase2-lab/lab.zerotier.json $extra > phase2-lab/run/pc$pc/agent.log 2>&1 < /dev/null & echo `$! > phase2-lab/run/pc$pc/agent.pid"
            if ($LASTEXITCODE -ne 0) { Write-Warning "[PC $pc] unreachable (skipped)" }
        }
        $dashPc = if ($Controller -ge 1 -and $Controller -le 6) { $Controller } else { 4 }
        Write-Host "`nDashboard URL: http://$($IPs[$dashPc]):7600"
    }
    'stop' {
        foreach ($pc in 1..6) {
            $target = "$User@$($IPs[$pc])"
            & ssh @SshOpts $target "pkill -f '^python3 phase2-lab/agent.py' || true; pkill -f 'target/release/cloud-node' || true"
            Write-Host "[PC $pc] stop sent"
        }
    }
    'status' {
        foreach ($pc in 1..6) {
            $url = "http://$($IPs[$pc]):7600/api/state"
            try {
                $null = Invoke-RestMethod -Uri $url -TimeoutSec 2
                Write-Host "  PC $pc ($($IPs[$pc]):7600): ONLINE"
            } catch {
                Write-Host "  PC $pc ($($IPs[$pc]):7600): OFFLINE"
            }
        }
    }
}
