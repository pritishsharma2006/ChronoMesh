# PowerShell 7.4+ on Docker Desktop (Linux containers).
# The parent can only operate on the disposable project created in this run.
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
if ($PSVersionTable.PSVersion -lt [version]'7.4') { throw 'PowerShell 7.4+ required' }
Get-Command go, docker | Out-Null
docker compose version | Out-Null
if ((docker info --format '{{.OSType}}') -ne 'linux') { throw 'Switch Docker to Linux containers' }
$project = 'cmreliability' + [guid]::NewGuid().ToString('N')
$saved = @{}
foreach ($key in 'CM_TEST_DIR','CM_TEST_SECRET','GOOS','CGO_ENABLED','GOARCH') {
    $saved[$key] = [Environment]::GetEnvironmentVariable($key)
}
function Invoke-TrialCompose {
    docker compose --project-name $project -f tests/system/compose.yml @args
}
$timer = [Diagnostics.Stopwatch]::StartNew()
$created = $false
$dir = $null
Push-Location (Split-Path $PSScriptRoot)
try {
    $dir = New-Item -ItemType Directory -Path "tmp/$project"
    $env:CM_TEST_DIR = "../../tmp/$project"
    $env:CM_TEST_SECRET = [guid]::NewGuid().ToString('N')
    $env:GOOS = 'linux'
    $env:GOARCH = docker version --format '{{.Server.Arch}}'
    $env:CGO_ENABLED = '0'
    $bin = New-Item -ItemType Directory -Path "$($dir.FullName)/bin"
    $control = New-Item -ItemType Directory -Path "$($dir.FullName)/control"
    go build -o "tmp/$project/bin/" ./cmd/...
    go test -tags reliability -c -o "tmp/$project/bin/system.test" ./tests/system
    Invoke-TrialCompose config --quiet
    $created = $true
    Invoke-TrialCompose up -d db prometheus
    $db = Invoke-TrialCompose ps -q db
    $ready = $false
    for ($i=0; $i -lt 100; $i++) {
        $state = docker inspect --format '{{.State.Running}}' $db
        if ($state -ne 'true') { throw 'Test database stopped' }
        if ((docker exec $db sh -c 'pg_isready -h 127.0.0.1 -U postgres || true') -match 'accepting connections') {
            $ready = $true
            break
        }
        Start-Sleep -Milliseconds 200
    }
    if (!$ready) { throw 'Test database did not initialize' }
    Invoke-TrialCompose up -d runner
    $runner = Invoke-TrialCompose ps -a -q runner
    $deadline = [datetime]::UtcNow.AddMinutes(13)
    $inspect = [datetime]::MinValue
    $paused = $false
    while ([datetime]::UtcNow -lt $deadline) {
        $request = Join-Path $control.FullName 'request'
        if (Test-Path -LiteralPath $request) {
            $action = [IO.File]::ReadAllText($request)
            switch -Exact ($action) {
                'redis-up'   { Invoke-TrialCompose up -d cache }
                'redis-down' { Invoke-TrialCompose stop -t 2 cache }
                'db-pause'   { Invoke-TrialCompose pause db; $paused = $true }
                'db-resume'  { Invoke-TrialCompose unpause db; $paused = $false }
                'db-restart' { Invoke-TrialCompose restart -t 5 db }
                'prom-down'  { Invoke-TrialCompose stop -t 3 prometheus }
                'prom-up'    { Invoke-TrialCompose start prometheus }
                default      { throw 'Unexpected fault request' }
            }
            Remove-Item -LiteralPath $request
        }
        if ([datetime]::UtcNow -gt $inspect) {
            if ((docker inspect --format '{{.State.Running}}' $runner) -eq 'false') { break }
            $inspect = [datetime]::UtcNow.AddSeconds(2)
        }
        Start-Sleep -Milliseconds 100
    }
    if ((docker inspect --format '{{.State.Running}}' $runner) -ne 'false') { throw 'Reliability runner deadline exceeded' }
    $logs = docker logs $runner
    $logs | ForEach-Object { Write-Host $_ }
    $results = @($logs | ForEach-Object { if ($_ -match 'EVIDENCE (.+)$') { $Matches[1] | ConvertFrom-Json } })
    $exitCode = docker inspect --format '{{.State.ExitCode}}' $runner
    $ok = $exitCode -eq '0' -and $results.Count -eq 3
    @{passed=$ok; seconds=$timer.Elapsed.TotalSeconds; trials=$results} | ConvertTo-Json -Depth 6
    if (!$ok) { throw 'Reliability checks failed' }
}
finally {
    try {
        if ($created) {
            if ($paused) { Invoke-TrialCompose unpause db }
            Invoke-TrialCompose down -t 5
        }
    }
    finally {
        foreach ($key in $saved.Keys) { [Environment]::SetEnvironmentVariable($key,$saved[$key]) }
        Pop-Location
        if ($dir -and $dir.Name -eq $project) {
            foreach ($file in 'bin/chronomesh','bin/worker','bin/scheduler','bin/system.test','control/request','control/next','control','bin') {
                $path = Join-Path $dir.FullName $file
                if (Test-Path -LiteralPath $path) { Remove-Item -LiteralPath $path }
            }
            Remove-Item -LiteralPath $dir.FullName
        }
    }
}
