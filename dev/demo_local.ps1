<#
  Local demo on Windows (Docker Desktop), without the VM.
  Opens one Windows Terminal window "energie" with one named tab per component,
  plus the browser tabs (offline dashboard, Spark UIs).

    powershell -ExecutionPolicy Bypass -File dev\demo_local.ps1          # start
    powershell -ExecutionPolicy Bypass -File dev\demo_local.ps1 -Reset   # empty topics + local data first
    powershell -ExecutionPolicy Bypass -File dev\demo_local.ps1 -Stop    # stop the Spark jobs

  Covered here: Kafka 4.2.2 (producer, consumers, alerts), Spark 4.1.4 streaming, MySQL 8 (Sqoop
  source tables), gateway log generator (Flume input), audit, offline dashboard.
  Flume, Sqoop, Hive, Airflow, Superset run in the platform container (dev/platform).
#>
param([switch]$Reset, [switch]$Stop)
$ErrorActionPreference = "Continue"
$Root = (Resolve-Path "$PSScriptRoot\..").Path
Set-Location $Root
$Compose = "docker compose -f dev/docker-compose.yml"

if ($Stop) {
  docker rm -f spark-raw spark-rt 2>$null | Out-Null
  Write-Host "Spark jobs stopped (Kafka and MySQL keep running: docker compose -f dev/docker-compose.yml stop)"
  exit 0
}

Write-Host "== Kafka + MySQL"
Invoke-Expression "$Compose up -d kafka mysql" | Out-Null
Start-Sleep 8
if ($Reset) {
  Write-Host "== Reset: topics and local data lake"
  docker rm -f spark-raw spark-rt 2>$null | Out-Null
  foreach ($t in "meter_readings", "energy_alerts") {
    docker exec energy-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $t 2>$null | Out-Null
  }
  Start-Sleep 5
  Remove-Item -Recurse -Force "dev\_data\datalake", "dev\_data\checkpoints", "dev\_data\gateway-logs" -ErrorAction SilentlyContinue
}
docker exec energy-kafka bash /project-kafka/create_topics.sh localhost:9092 2>$null | Select-String "Created"
New-Item -ItemType Directory -Force "dev\_data\gateway-logs" | Out-Null

function Open-Tab($title, $command) {
  $full = "`$Host.UI.RawUI.WindowTitle = '$title'; Set-Location '$Root'; Write-Host '### $title' -ForegroundColor Cyan; $command"
  $enc = [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes($full))
  Start-Process wt.exe -ArgumentList "-w energie new-tab --title `"$title`" powershell -NoExit -EncodedCommand $enc"
  Start-Sleep -Milliseconds 900
}

Open-Tab "1 Spark raw (Kafka->HDFS)" `
  "$Compose run --rm -p 4040:4040 --name spark-raw spark /project/spark/raw_archiver.py --bootstrap kafka:29092 --base file:///data --trigger '10 seconds'"
Open-Tab "2 Spark KPI + alertes" `
  "$Compose run --rm -p 4041:4040 --name spark-rt spark /project/spark/realtime_kpis.py --bootstrap kafka:29092 --base file:///data --tariffs-path /project/data/seeds/tariffs.csv --trigger '15 seconds' --window '1 minute' --watermark '15 seconds' --no-data-seconds 90 --console"
Open-Tab "3 Producteur Kafka" `
  "Write-Host 'Demarrage dans 60 s (le temps que Spark demarre)...'; Start-Sleep 60; python producer/meter_producer.py --slot-seconds 3 --spike-meter MTR000146 --spike-at-slot 40 --spike-kwh 4.5 --silence-meter MTR000003 --silence-at-slot 30"
Open-Tab "4 Consommateur meter_readings" `
  "docker exec -it energy-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic meter_readings --property print.key=true --property print.partition=true"
Open-Tab "5 Alertes energy_alerts" `
  "docker exec -it energy-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic energy_alerts --from-beginning"
Open-Tab "6 Logs passerelles (entree Flume)" `
  "Start-Sleep 60; python flume/generate_gateway_logs.py --slot-seconds 3 --output dev/_data/gateway-logs/gateway-generator.log"
Open-Tab "7 MySQL energy_db (source Sqoop)" `
  "docker exec -it energy-mysql mysql -uetl -pEtl#2026energy energy_db"
Open-Tab "8 Controle (audit, groupes)" `
  "Write-Host 'Commandes utiles :' -ForegroundColor Yellow; Write-Host '  python tools/audit_counts.py --local-dir dev/_data/datalake/raw/meter_readings'; Write-Host '  docker exec energy-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list'; Write-Host '  docker exec energy-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic meter_readings'; Write-Host '  docker exec energy-kafka /opt/kafka/bin/kafka-topics.sh --version'; Write-Host '  python producer/send_test_reading.py --meter-id MTR000002 --household-id MAC000002 --kwh 4.5'"

Write-Host "== Browser: offline dashboard and Spark UIs (the UIs answer once the jobs are up)"
Start-Process "$Root\demo\dashboard_preview.html"
Start-Sleep 45
Start-Process "http://localhost:4040"
Start-Process "http://localhost:4041"
Write-Host "Done. Stop the Spark jobs with: powershell -File dev\demo_local.ps1 -Stop"
