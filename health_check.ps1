# ============================================================
# STREAMING PIPELINE HEALTH CHECK
# ============================================================

Write-Host "`n========================================" -ForegroundColor Cyan
Write-Host "STREAMING PIPELINE HEALTH CHECK" -ForegroundColor Cyan
Write-Host "========================================`n" -ForegroundColor Cyan

# Check 1: Docker Containers
Write-Host "[1/6] Checking Docker Containers..." -ForegroundColor Yellow
try {
    $containers = docker ps --format "{{json .}}" | ForEach-Object { $_ | ConvertFrom-Json }
    $runningCount = ($containers | Where-Object { $_.State -eq "running" }).Count
    $totalCount = $containers.Count

    if ($runningCount -eq $totalCount -and $totalCount -gt 0) {
        Write-Host "  OK : All containers running ($runningCount/$totalCount)" -ForegroundColor Green
    }
    else {
        Write-Host "  X : Some containers down ($runningCount/$totalCount)" -ForegroundColor Red
        docker ps
    }
}
catch {
    Write-Host "  IMPORTANT : Could not check containers. Is Docker running?" -ForegroundColor Yellow
}

# Check 2: Kafka Availability
Write-Host "`n[2/6] Checking Kafka..." -ForegroundColor Yellow
docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092 >$null 2>&1
if ($LASTEXITCODE -eq 0) {
    Write-Host "  OK :  Kafka is responding" -ForegroundColor Green
}
else {
    Write-Host "  NO : Kafka not responding" -ForegroundColor Red
}

# Check 3: Kafka Topic
Write-Host "`n[3/6] Checking Kafka Topic 'raw-messages'..." -ForegroundColor Yellow
$topicExists = docker exec kafka kafka-topics --list --bootstrap-server localhost:9092 2>&1 | Select-String "raw-messages"

if ($topicExists) {
    Write-Host "  OK: Topic exists" -ForegroundColor Green

    # Get message count
    $offset = docker exec kafka kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic raw-messages 2>&1
    if ($offset -match ":(\d+)$") {
        $messageCount = [int]$matches[1]
        Write-Host " ______ Messages in topic: ___ $messageCount" -ForegroundColor Cyan
    }
    else {
        Write-Host "  IMPORTANT : Could not determine message count" -ForegroundColor Yellow
    }
}
else {
    Write-Host "  NO :  Topic does not exist" -ForegroundColor Red
}

# Check 4: Consumer Group Lag
Write-Host "`n[4/6] Checking Spark Consumer Lag..." -ForegroundColor Yellow
$consumerGroup = docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group spark-kafka-streaming 2>&1
if ($consumerGroup -match "LAG") {
    $lagLine = $consumerGroup | Select-String "raw-messages"
    Write-Host "  OK : Consumer group active" -ForegroundColor Green
    Write-Host "  $lagLine" -ForegroundColor Cyan
}
else {
    Write-Host "  IMPORTANT :  No active consumer group (Spark may not be running)" -ForegroundColor Yellow
}

# Check 5: Spark Master
Write-Host "`n[5/6] Checking Spark Master..." -ForegroundColor Yellow
try {
    $sparkUI = Invoke-WebRequest -Uri "http://localhost:8080" -TimeoutSec 5 -UseBasicParsing
    Write-Host "  OK :Spark Master UI accessible (http://localhost:8080)" -ForegroundColor Green
}
catch {
    Write-Host "  NO :  Spark Master UI not accessible" -ForegroundColor Red
}

# Check 6: Spark Streaming Job
Write-Host "`n[6/6] Checking Spark Streaming Job..." -ForegroundColor Yellow
try {
    $sparkApp = Invoke-WebRequest -Uri "http://localhost:4040" -TimeoutSec 5 -UseBasicParsing
    Write-Host "  OK :  Spark Application UI accessible (http://localhost:4040)" -ForegroundColor Green
    Write-Host "  [Tip] Check the Streaming tab for live metrics" -ForegroundColor Cyan
}
catch {
    Write-Host "  IMPORTANT :  Spark Application UI not accessible (job may not be running)" -ForegroundColor Yellow
}

# Summary
Write-Host "`n========================================" -ForegroundColor Cyan
Write-Host "HEALTH CHECK COMPLETE" -ForegroundColor Cyan
Write-Host "========================================`n" -ForegroundColor Cyan

# Quick Actions
Write-Host 'Quick Actions:' -ForegroundColor Yellow
Write-Host '  • View Kafka messages:  docker exec -it kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic raw-messages --from-beginning --max-messages 5'
Write-Host '  • View Spark logs:      docker logs spark-master --tail 50'
Write-Host '  • Check consumer lag:   docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group spark-kafka-streaming'
Write-Host ''
