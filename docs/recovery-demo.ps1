# Run in a new PowerShell 7 process from the repository root on Windows.
param([switch]$Replay)
$ErrorActionPreference = 'Stop'
$bin = New-Item -ItemType Directory -Path (Join-Path ([IO.Path]::GetTempPath()) ([guid]::NewGuid().ToString()))
$children = [Collections.Generic.List[Diagnostics.Process]]::new()
$listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
$pg = $redis = $null

function Start-DemoProcess([string]$name) {
    $child = Start-Process (Join-Path $bin.FullName "$name.exe") -WindowStyle Hidden -PassThru
    $children.Add($child)
    return $child
}

function Wait-DemoRequest {
    $accept = $listener.AcceptTcpClientAsync()
    if (!$accept.Wait(15000)) { throw 'No HTTP request received' }
    $client = $accept.Result
    $client.ReceiveTimeout = 5000
    $reader = [IO.StreamReader]::new($client.GetStream())
    $headers = @{}
    while ($line = $reader.ReadLine()) {
        if ($line -match '^([^:]+): (.+)$') { $headers[$Matches[1]] = $Matches[2] }
    }
    if ($headers['X-ChronoMesh-Job-ID'] -ne $job.id) { throw 'Wrong job' }
    Write-Host "Received attempt $($headers['X-ChronoMesh-Attempt']) for $($job.id)"
    return $client
}

try {
    go build -o "$($bin.FullName)\" ./cmd/...
    if ($LASTEXITCODE) { throw 'Build failed' }
    $pg = docker run --rm -d -p 127.0.0.1::5432 -e POSTGRES_PASSWORD=demo postgres:17
    if ($LASTEXITCODE) { throw 'PostgreSQL startup failed' }
    $redis = docker run --rm -d -p 127.0.0.1::6379 redis:7-alpine
    if ($LASTEXITCODE) { throw 'Redis startup failed' }
    $pgAddr = docker port $pg 5432/tcp
    $redisAddr = docker port $redis 6379/tcp
    $env:METRICS_ENABLED = 'false'
    $env:DATABASE_URL = "postgres://postgres:demo@$pgAddr/postgres?sslmode=disable"
    $env:REDIS_URL = "redis://$redisAddr/0"
    $env:REDIS_NOTIFICATIONS_ENABLED = 'true'
    $env:LEASE_DURATION = '2s'
    $env:HEARTBEAT_INTERVAL = '500ms'
    $env:HEARTBEAT_OPERATION_TIMEOUT = '300ms'
    $env:SCHEDULER_POLL_INTERVAL = '200ms'
    $env:POLL_INTERVAL = '300ms'
    $listener.Start()
    $env:HTTP_ADDR = $listener.LocalEndpoint.ToString()
    $listener.Stop()
    $listener.Start()
    $env:WORKER_ALLOWLIST = $listener.LocalEndpoint.ToString()
    for ($i=0; $i -lt 40; $i++) {
        docker exec $pg pg_isready -h 127.0.0.1 -U postgres | Out-Null
        if (!$LASTEXITCODE) { break }
        Start-Sleep -Milliseconds 500
    }
    if ($LASTEXITCODE) { throw 'Database unavailable' }
    $api = Start-DemoProcess chronomesh
    $jobs = "http://$env:HTTP_ADDR/api/v1/jobs"
    for ($i=0; $i -lt 40; $i++) {
        if ($api.HasExited) { throw 'API stopped' }
        try { Invoke-RestMethod $jobs -TimeoutSec 2 | Out-Null; break } catch { Start-Sleep -Milliseconds 250 }
    }
    if ($i -eq 40) { throw 'API unavailable' }
    $scheduler = Start-DemoProcess scheduler
    $env:WORKER_ID = 'demo-A'
    $first = Start-DemoProcess worker
    if ($Replay) {
        $body = @{name='replay'; target_url="http://$env:WORKER_ALLOWLIST/test"; max_attempts=1} | ConvertTo-Json
        $job = Invoke-RestMethod -Method Post -Uri $jobs -ContentType application/json -Body $body
        $source = $job.id
        $client = Wait-DemoRequest
        $failure = [Text.Encoding]::ASCII.GetBytes("HTTP/1.1 503 Unavailable`r`nContent-Length: 0`r`nConnection: close`r`n`r`n")
        $client.GetStream().Write($failure,0,$failure.Length)
        $client.Dispose()
        $dead = "http://$env:HTTP_ADDR/api/v1/dead-letter/jobs"
        for ($i=0; $i -lt 40; $i++) {
            if ((Invoke-RestMethod $dead).jobs.id -contains $source) { break }
            Start-Sleep -Milliseconds 250
        }
        if ($i -eq 40) { throw 'Expected dead-letter job' }
        Invoke-RestMethod "$dead/$source" | Select-Object id,status,attempt_count,last_error
        $headers = @{'Idempotency-Key'=[guid]::NewGuid().ToString()}
        $uri = "$dead/$source/replay"
        $job = Invoke-RestMethod -Method Post -Uri $uri -Headers $headers -StatusCodeVariable code
        if ($code -ne 201 -or $job.replayed_from_job_id -ne $source -or $job.id -eq $source) { throw 'Replay failed' }
        $client = Wait-DemoRequest
        $reply = [Text.Encoding]::ASCII.GetBytes("HTTP/1.1 204 No Content`r`nConnection: close`r`n`r`n")
        $client.GetStream().Write($reply,0,$reply.Length)
        $client.Dispose()
        for ($i=0; $i -lt 40; $i++) {
            if ((Invoke-RestMethod "$jobs/$($job.id)").status -eq 'succeeded') { break }
            Start-Sleep -Milliseconds 250
        }
        $again = Invoke-RestMethod -Method Post -Uri $uri -Headers $headers -ContentType application/json -Body '{}' -StatusCodeVariable code
        if ($code -ne 200 -or $again.id -ne $job.id -or $again.status -ne 'succeeded') { throw 'Repeat failed' }
        $again | Select-Object id,status,attempt_count,replayed_from_job_id
        return
    }
    $body = @{name='crash'; target_url="http://$env:WORKER_ALLOWLIST/test"; max_attempts=2; timeout_ms=20000} | ConvertTo-Json
    $job = Invoke-RestMethod -Method Post -Uri $jobs -ContentType application/json -Body $body
    $one = Wait-DemoRequest
    $first.Kill()
    $first.WaitForExit()
    $one.Dispose()
    $env:WORKER_ID = 'demo-B'
    $second = Start-DemoProcess worker
    $two = Wait-DemoRequest
    $reply = [Text.Encoding]::ASCII.GetBytes("HTTP/1.1 204 No Content`r`nConnection: close`r`n`r`n")
    $two.GetStream().Write($reply,0,$reply.Length)
    $two.Dispose()
    for ($i=0; $i -lt 40; $i++) {
        $history = (Invoke-RestMethod "$jobs/$($job.id)/attempts").attempts
        if (($history.status -join ',') -eq 'abandoned,succeeded') { break }
        Start-Sleep -Milliseconds 250
    }
    $history | Format-Table attempt_number,worker_id,status,error_details
    if ($i -eq 40) { throw 'Recovery failed' }
} finally {
    $listener.Stop()
    foreach ($child in $children) {
        if (!$child.HasExited) { $child.Kill(); $child.WaitForExit() }
    }
    foreach ($id in @($redis,$pg)) {
        if ($id -match '^[0-9a-f]{64}$') { docker stop $id | Out-Null }
    }
    foreach ($file in 'chronomesh.exe','scheduler.exe','worker.exe') {
        $path = Join-Path $bin.FullName $file
        if (Test-Path -LiteralPath $path) { Remove-Item -LiteralPath $path }
    }
    Remove-Item -LiteralPath $bin.FullName
}
