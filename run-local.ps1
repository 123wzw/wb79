param(
    [switch]$SkipCollector
)

$projectDir = "D:\桌面\wabiaozhu\wb\wb79"
$env:PYTHONPATH = $projectDir

if (-not $SkipCollector) {
    $chTest = Test-NetConnection -ComputerName localhost -Port 9000 -WarningAction SilentlyContinue
    if (-not $chTest.TcpTestSucceeded) {
        Write-Host "[WARN] ClickHouse not detected on localhost:9000" -ForegroundColor Red
        Write-Host "       Start ClickHouse first: docker run -d -p 9000:9000 -p 8123:8123 clickhouse/clickhouse-server:24.1" -ForegroundColor Yellow
        Write-Host "       Or run with -SkipCollector to skip the collector service" -ForegroundColor Yellow
        Write-Host ""
        $answer = Read-Host "Continue without Collector? (y/N)"
        if ($answer -ne "y") { exit 1 }
        $SkipCollector = $true
    }
}

$procs = @()

if (-not $SkipCollector) {
    $env:CLICKHOUSE_HOST = "localhost"
    $env:CLICKHOUSE_PORT = "9000"
    $env:GRPC_PORT = "50052"
    $env:HTTP_PORT = "8081"
    Write-Host "[Run] Starting Collector on :50052 (gRPC) :8081 (HTTP)" -ForegroundColor Green
    $p1 = Start-Process -FilePath "python" -ArgumentList "collector\server.py" -WorkingDirectory $projectDir -PassThru
    $procs += $p1
    Start-Sleep -Seconds 3
}

$env:GRPC_PORT = "50051"
$env:COLLECTOR_ADDR = "localhost:50052"
Write-Host "[Run] Starting Service B on :50051 (gRPC)" -ForegroundColor Yellow
$p2 = Start-Process -FilePath "python" -ArgumentList "service-b\server.py" -WorkingDirectory $projectDir -PassThru
$procs += $p2
Start-Sleep -Seconds 2

$env:HTTP_PORT = "8080"
$env:SERVICE_B_ADDR = "localhost:50051"
$env:COLLECTOR_ADDR = "localhost:50052"
Write-Host "[Run] Starting Service A on :8080 (HTTP)" -ForegroundColor Cyan
$p3 = Start-Process -FilePath "python" -ArgumentList "service-a\server.py" -WorkingDirectory $projectDir -PassThru
$procs += $p3

Write-Host ""
Write-Host "All services started! (PIDs: $($procs.Id -join ', '))" -ForegroundColor Green
Write-Host ""
Write-Host "  Service A HTTP : http://localhost:8080/call" -ForegroundColor White
if (-not $SkipCollector) {
    Write-Host "  Collector HTTP : http://localhost:8081/api/latency" -ForegroundColor White
}
Write-Host ""
Write-Host "Test commands:" -ForegroundColor Magenta
Write-Host '  Invoke-RestMethod -Uri "http://localhost:8080/call" -Method POST -ContentType "application/json" -Body ''{"payload":"test","delay_ms":200}''' -ForegroundColor Gray
if (-not $SkipCollector) {
    Write-Host '  Invoke-RestMethod -Uri "http://localhost:8081/api/latency?service_name=service-a&start_time=2026-01-01 00:00:00&end_time=2027-01-01 00:00:00&interval=60"' -ForegroundColor Gray
}
Write-Host ""
Write-Host "Press Ctrl+C to stop all services" -ForegroundColor DarkGray

try {
    while ($true) { Start-Sleep -Seconds 1 }
} finally {
    Write-Host "`nStopping services..." -ForegroundColor Yellow
    foreach ($p in $procs) {
        if (-not $p.HasExited) { Stop-Process -Id $p.Id -Force }
    }
    Write-Host "All services stopped." -ForegroundColor Green
}
