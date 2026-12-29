<#
Local benchmark: standalone store vs 1-node Raft vs 3-node Raft, as real
processes on this machine, driven over HTTP by cmd/loadgen.
Numbers are local-laptop numbers (loopback network, one disk), not a
production claim. Usage:  powershell -File scripts/bench-local.ps1 [-Duration 10]
#>
param([int]$Duration = 10, [int]$Warmup = 2, [string]$Out = "bench/results")

$ErrorActionPreference = "Stop"
$root = Split-Path $PSScriptRoot -Parent
Set-Location $root
$stamp = Get-Date -Format "yyyyMMdd-HHmmss"
$work = Join-Path $env:TEMP "ttlkv-bench-$stamp"
New-Item -ItemType Directory -Force $work, (Join-Path $root $Out) | Out-Null
$resultFile = Join-Path $root "$Out/bench-$stamp.jsonl"

go build -o "$work/server.exe" ./cmd/server
go build -o "$work/loadgen.exe" ./cmd/loadgen

$procs = @()
function Start-Node($id, $httpPort, $peers) {
    $env:ADDR = "127.0.0.1:$httpPort"
    if ($peers) {
        $env:PEERS = $peers; $env:NODE_ID = $id
        $env:DATA_DIR = Join-Path $work "data-$script:scenario-$id"
    } else { Remove-Item Env:PEERS, Env:NODE_ID, Env:DATA_DIR -ErrorAction SilentlyContinue }
    $log = Join-Path $work "$script:scenario-$id.log"
    $p = Start-Process "$work/server.exe" -PassThru -WindowStyle Hidden -RedirectStandardError $log -RedirectStandardOutput "$log.out"
    $script:procs += $p
}
function Stop-All { foreach ($p in $script:procs) { if (!$p.HasExited) { Stop-Process -Id $p.Id -Force } }; $script:procs = @() }

function Run-Load($label, $targets, $discover) {
    $disc = if ($discover) { "-discover" } else { "" }
    foreach ($spec in @(@("put", 1, ""), @("put", 16, ""), @("get", 16, ""), @("get", 16, "-stale"))) {
        $op, $c, $extra = $spec
        $lab = "$label $op c=$c $extra".Trim()
        $lg = @("-targets", $targets, "-op", $op, "-c", $c, "-d", "${Duration}s", "-warmup", "${Warmup}s", "-label", $lab, "-json")
        # Writes and linearizable reads go to the leader; stale reads are
        # spread over every node, which is the point of allowing them.
        if ($disc -and -not $extra) { $lg += $disc }
        if ($extra) { $lg += $extra }
        $line = & "$work/loadgen.exe" @lg
        $line | Add-Content $resultFile
        Write-Host $line
    }
}

try {
    $script:scenario = "standalone"
    Start-Node "s" 18081 $null
    Start-Sleep 1
    Run-Load "standalone" "http://127.0.0.1:18081" $false
    Stop-All

    $script:scenario = "raft1"
    Start-Node "n1" 18081 "n1=127.0.0.1:17001=http://127.0.0.1:18081"
    Run-Load "raft-1node" "http://127.0.0.1:18081" $true
    Stop-All

    $script:scenario = "raft3"
    $peers = "n1=127.0.0.1:17001=http://127.0.0.1:18081,n2=127.0.0.1:17002=http://127.0.0.1:18082,n3=127.0.0.1:17003=http://127.0.0.1:18083"
    Start-Node "n1" 18081 $peers; Start-Node "n2" 18082 $peers; Start-Node "n3" 18083 $peers
    Run-Load "raft-3node" "http://127.0.0.1:18081,http://127.0.0.1:18082,http://127.0.0.1:18083" $true
} finally {
    Stop-All
}
Write-Host "results: $resultFile"
