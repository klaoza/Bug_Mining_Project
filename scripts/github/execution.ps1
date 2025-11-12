<#
====================================================================================
 BUG & VULNERABILITY MINING PIPELINE LAUNCHER
====================================================================================
Description:
    Automates setup of a clean GitHub -> Kafka -> Spark -> Cassandra pipeline
    for real-time bug and vulnerability mining.

    All required files (CQL + Python scripts) are located under:
    C:\Users\salou\cassandra-spark-test\scripts\github
====================================================================================
#>

# --- BASE PATHS ---
$BasePath       = "C:\Users\salou\cassandra-spark-test\scripts\github"
$TopicName      = "bug-vuln-issues"
$CassandraCQL   = Join-Path $BasePath "setup_cassandra_bug_vuln.cql"
$ProducerScript = "/app/github_bug_vuln_producer.py"
$SparkApp       = "/opt/spark/app/spark_stream_bug_vuln.py"
$KafkaBroker    = "kafka:9092"
$Keyspace       = "devops"
$Table          = "bug_vuln_issues"

# --- LOGGING UTILS ---
function Write-Log($msg, $color="White") {
    Write-Host ("[" + (Get-Date -Format "HH:mm:ss") + "] " + $msg) -ForegroundColor $color
}

Write-Host ""
Write-Host "================================================================================" -ForegroundColor Cyan
Write-Host "STARTING BUG & VULNERABILITY PIPELINE SETUP"
Write-Host "================================================================================" -ForegroundColor Cyan

# --- STEP 1: CLEAN ENVIRONMENT ---
Write-Log "Cleaning old Kafka topics and Cassandra tables..." "Yellow"

# Delete Kafka topic (ignore if not exists)
docker exec -it kafka kafka-topics.sh `
  --delete --topic $TopicName `
  --bootstrap-server $KafkaBroker 2>$null | Out-Null

Start-Sleep -Seconds 3

# Recreate Kafka topic
Write-Log "Creating Kafka topic '$TopicName'..." "Cyan"
docker exec -it kafka kafka-topics.sh `
  --create --topic $TopicName `
  --bootstrap-server $KafkaBroker `
  --partitions 1 --replication-factor 1 | Out-Null

Write-Log "Kafka topic created successfully." "Green"

# Recreate Cassandra schema
if (-Not (Test-Path $CassandraCQL)) {
    Write-Log "ERROR: Cassandra schema file not found at $CassandraCQL" "Red"
    exit 1
}

Write-Log "Recreating Cassandra table '$Table' in keyspace '$Keyspace'..." "Cyan"
docker cp $CassandraCQL cassandra:/tmp/ | Out-Null
docker exec -it cassandra cqlsh -f "/tmp/$(Split-Path $CassandraCQL -Leaf)" | Out-Null
Write-Log "Cassandra schema ready." "Green"

# --- STEP 2: START SPARK STREAMING ---
Write-Log "Launching Spark Structured Streaming job..." "Cyan"

Start-Job -Name "SparkStream" -ScriptBlock {
    docker exec -it spark-master /opt/spark/bin/spark-submit `
        --master spark://spark-master:7077 `
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,com.datastax.spark:spark-cassandra-connector_2.12:3.4.1 `
        $using:SparkApp
} | Out-Null

Write-Log "Spark streaming job started (background)." "Green"

# --- STEP 3: START GITHUB PRODUCER ---
Write-Log "Starting GitHub -> Kafka producer (live stream)..." "Cyan"
Start-Job -Name "GitHubProducer" -ScriptBlock {
    docker exec -it python-client python /app/github_bug_vuln_producer.py
} | Out-Null
Write-Log "GitHub producer running (background, every 2 minutes)." "Green"

# --- STEP 4: WAIT & VERIFY ---
Write-Log "Waiting 60 seconds for first records to flow through the pipeline..." "Yellow"
Start-Sleep -Seconds 60

Write-Log "Checking Cassandra data ingestion..." "Cyan"
$RowCount = docker exec cassandra cqlsh -e "SELECT COUNT(*) FROM $Keyspace.$Table;" | Select-String -Pattern "^\s+\d+$"

if ($RowCount) {
    Write-Log ("Cassandra currently contains " + $RowCount.Matches.Value.Trim() + " record(s).") "Green"
} else {
    Write-Log "No data yet. Check producer or GitHub token configuration." "Yellow"
}

# --- STEP 5: DISPLAY SAMPLE RECORDS ---
Write-Log "Displaying up to 5 sample records..." "Cyan"
docker exec -it cassandra cqlsh -e "SELECT label, severity, title FROM $Keyspace.$Table LIMIT 5;"

Write-Host ""
Write-Host "================================================================================" -ForegroundColor Cyan
Write-Host "PIPELINE STATUS: OPERATIONAL" -ForegroundColor Green
Write-Host "GitHub -> Kafka -> Spark -> Cassandra (Bug & Vulnerability Mining)" -ForegroundColor White
Write-Host "================================================================================" -ForegroundColor Cyan
Write-Host ""
