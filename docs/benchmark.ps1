#requires -Version 7.4
param(
    [ValidateSet('combined','api','backlog','sustained','scale','fixed','concurrency','delay','redis','schedule','recovery','observe','repository','plans','demo','latency','throughput','tuning','all')]
    [string]$Scenario='combined',
    [ValidateRange(1,10000)][int]$Jobs=1000,
    [ValidateRange(1,30)][int]$Trials=5,
    [ValidateRange(1,8)][int]$Workers=1,
    [ValidateRange(1,32)][int]$Concurrency=8,
    [ValidateRange(0,500)][int]$DelayMs=10,
    [ValidateRange(10,3000)][int]$PollMs=100,
    [ValidateRange(2,90)][int]$Seconds=10,
    [string]$OutputDirectory='tmp/benchmarks',
    [switch]$Profile
)
if ($Scenario -in 'repository','all' -and $Trials -gt 8) { throw 'Use at most eight rounds per database fixture to keep every batch populated' }
if ($Profile -and ($Scenario -ne 'combined' -or $Workers -ne 1 -or $Trials -ne 1)) {
    throw 'Profile one combined trial with one worker to keep profiles independent'
}
$ErrorActionPreference='Stop'
$PSNativeCommandUseErrorActionPreference=$true
Get-Command go,docker | Out-Null
docker compose version
if ((docker info --format '{{.OSType}}') -ne 'linux') { throw 'Linux Docker required' }
$project='cmperf'+[guid]::NewGuid().ToString('N')
function Invoke-PerfCompose {
    docker compose --project-name $project -f tests/system/performance.yml @args
}
$saved=@{}
foreach ($key in 'PERF_DIR','PERF_SECRET','PERF_CONFIG','GOOS','GOARCH','CGO_ENABLED') {
    $saved[$key]=[Environment]::GetEnvironmentVariable($key)
}
$created=$false
$dir=$null
$dest=Join-Path ([IO.Path]::GetFullPath($OutputDirectory,$PWD.Path)) $project
Push-Location (Split-Path $PSScriptRoot)
try {
    $ownedPath=Join-Path $PWD "tmp/$project"
    $dir=New-Item -ItemType Directory -Path "tmp/$project"
    $bin=New-Item -ItemType Directory -Path "$dir/bin"
    $data=New-Item -ItemType Directory -Path "$dir/data"
    $env:PERF_DIR="../../tmp/$project"
    $env:PERF_SECRET=[guid]::NewGuid().ToString('N')
    $env:GOOS='linux'
    $env:GOARCH=docker version --format '{{.Server.Arch}}'
    $env:CGO_ENABLED='0'
    $env:PERF_CONFIG=@{Scenario=$Scenario.ToLowerInvariant();Jobs=$Jobs;Trials=$Trials;Workers=$Workers
        Concurrency=$Concurrency;Delay=$DelayMs;Poll=$PollMs;Seconds=$Seconds;Profile=$Profile.IsPresent
        Docker=(docker info --format '{{.ServerVersion}} {{.NCPU}} {{.MemTotal}}')} | ConvertTo-Json -Compress
    go build -o "tmp/$project/bin/" ./cmd/...
    if ($Profile) {
        $main=(Resolve-Path 'cmd/worker/main.go').Path
        $code=[IO.File]::ReadAllText($main)
        $patched=$code.Replace('func main() {',"func main() {`n defer profileWorker()()")
        if ($code -eq $patched) { throw 'Worker entry point changed' }
        [IO.File]::WriteAllText("$dir/main.go",$patched)
        $replace=@{}
        $replace[$main]="$dir/main.go"
        $replace[(Join-Path $PWD 'cmd/worker/perf_profile.go')]=(Resolve-Path 'tests/system/testdata/profile.go').Path
        @{Replace=$replace} | ConvertTo-Json | Set-Content "$dir/overlay.json"
        go build "-overlay=$dir/overlay.json" -o "$bin/worker" ./cmd/worker
    }
    # Count actual full-channel drops and empty successful scans only in the Redis comparison.
    if ($Scenario -in 'all','redis') {
        $replace=@{}
        foreach ($item in @(
            @('notify/subscriber.go','case s.wake <- struct{}{}:\s*default:', 'if s.metrics != nil { s.metrics.Received.WithLabelValues("merged").Inc() }'),
            @('worker/pool.go','m.DB\("claim", start, err\)', 'if m != nil && err == nil && len(claims)==0 { m.Wakeups.WithLabelValues("empty").Inc() }')
        )) {
            $src=(Resolve-Path "internal/$($item[0])").Path
            $target=Join-Path $dir.FullName (Split-Path $src -Leaf)
            $code=[IO.File]::ReadAllText($src)
            if ([regex]::Matches($code,$item[1]).Count -ne 1) { throw 'Counter insertion point changed' }
            [IO.File]::WriteAllText($target,($code -creplace $item[1],('$0'+"`n"+$item[2])))
            $replace[$src]=$target
        }
        @{Replace=$replace} | ConvertTo-Json | Set-Content "$dir/overlay.json"
        go build "-overlay=$dir/overlay.json" -o "$bin/probe" ./cmd/worker
    }
    go test -tags reliability,performance -c -o "$bin/perf.test" ./tests/system
    Invoke-PerfCompose config --quiet
    $created=$true
    Invoke-PerfCompose up -d --wait db cache prometheus
    Invoke-PerfCompose run --no-deps --rm --use-aliases -T runner
    if (!(Test-Path "$data/summary.txt")) { throw 'Missing benchmark summary' }
    if ($Profile -and !(Test-Path "$data/worker-cpu.pprof")) { throw 'Missing worker profile' }
    Get-Content "$data/summary.txt"
} finally {
    try {
        if ($created) { Invoke-PerfCompose down -t 5 }
    } finally {
        foreach ($key in $saved.Keys) { [Environment]::SetEnvironmentVariable($key,$saved[$key]) }
        Pop-Location
        if ($dir -and $dir.Name -eq $project -and $dir.Parent.Name -eq 'tmp' -and (Resolve-Path -LiteralPath $dir.FullName).Path -eq $ownedPath) {
            if (Test-Path "$dir/data") {
                New-Item -ItemType Directory -Path $dest | Out-Null
                Copy-Item "$dir/data/*" -Destination $dest
                Write-Host "Evidence $dest"
            }
            Remove-Item -LiteralPath $dir.FullName -Recurse
        }
    }
}
