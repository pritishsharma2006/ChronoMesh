# Run with pwsh -NoProfile -File ./docs/observability-demo.ps1 from the repository root.
param([switch]$Explore)
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
$project = 'cmobs' + [guid]::NewGuid().ToString('N')
$env:CM_DEMO_SECRET = [guid]::NewGuid().ToString('N')
$env:CM_GRAFANA_PASSWORD = if ($Explore) { Read-Host 'Set a temporary Grafana admin password' -MaskInput } else { [guid]::NewGuid().ToString('N') }
if (!$env:CM_GRAFANA_PASSWORD) { throw 'A temporary password is required' }
$env:CM_BIN_DIR = "../../tmp/$project"
$bin = New-Item -ItemType Directory -Path "tmp/$project"
function Invoke-DemoCompose {
    docker compose -p $project -f deploy/observability/compose.yml -f deploy/observability/demo.yml --profile dashboard @args
}
function Wait-DemoCondition([scriptblock]$Condition) {
    for ($i = 0; $i -lt 100; $i++) {
        if (& $Condition) { return }
        Start-Sleep -Milliseconds 250
    }
    throw "Timed out waiting for $Condition"
}
try {
    $env:GOOS = 'linux'
    $env:CGO_ENABLED = '0'
    go build -o "tmp/$project/" ./cmd/...
    Invoke-DemoCompose up -d receiver db cache
    $env:CM_RECEIVER_IP = docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' (Invoke-DemoCompose ps -q receiver)
    Invoke-DemoCompose up -d
    Invoke-DemoCompose exec -T prometheus promtool check config /etc/prometheus/prometheus.yml
    $prom = 'http://127.0.0.1:19090/api/v1/query?query='
    Wait-DemoCondition {
        try { @((Invoke-RestMethod ($prom + 'up')).data.result | Where-Object { $_.value[1] -eq '1' }).Count -eq 4 }
        catch { $false }
    }
    $jobs = 'http://127.0.0.1:18080/api/v1/jobs'
    foreach ($task in 'long','retry','reject') {
        $body = @{ name = $task; target_url = "http://$($env:CM_RECEIVER_IP):8090/$task"; initial_backoff_ms = 200 } | ConvertTo-Json
        $j = Invoke-RestMethod -Uri $jobs -Method Post -ContentType application/json -Body $body
        $expected = if ($task -eq 'reject') { 'dead_letter' } else { 'succeeded' }
        Wait-DemoCondition { (Invoke-RestMethod "$jobs/$($j.id)").status -eq $expected }
        Invoke-RestMethod "$jobs/$($j.id)" | Select-Object name, status, attempt_count
    }
    $uri = "http://127.0.0.1:18080/api/v1/dead-letter/jobs/$($j.id)/replay"
    $child = Invoke-RestMethod -Method Post -Uri $uri -Headers @{'Idempotency-Key'='demo-replay'}
    Wait-DemoCondition { (Invoke-RestMethod "$jobs/$($child.id)").status -eq 'succeeded' }
    Wait-DemoCondition {
        $query = [uri]::EscapeDataString('sum(chronomesh_job_completions_total{status="succeeded"})')
        (Invoke-RestMethod ($prom + $query)).data.result[0].value[1] -eq '3'
    }
    (Invoke-RestMethod ($prom + 'up')).data.result | ForEach-Object { "$($_.metric.instance) up=$($_.value[1])" }
    Invoke-DemoCompose exec -T db psql -U postgres -Atc 'SELECT status,count(*) FROM jobs GROUP BY status'
    if ($Explore) {
        Write-Host "Open http://127.0.0.1:13000/d/chronomesh with admin and your temporary password"
        Read-Host 'Press Enter to remove this disposable project'
    }
}
finally {
    Invoke-DemoCompose down
    foreach ($file in 'chronomesh','worker','scheduler') {
        $path = Join-Path $bin.FullName $file
        if (Test-Path -LiteralPath $path) { Remove-Item -LiteralPath $path }
    }
    Remove-Item -LiteralPath $bin.FullName
}
