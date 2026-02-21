Write-Host "Creating Kafka topics..." -ForegroundColor Yellow

docker exec kafka kafka-topics --create `
    --topic clicks `
    --bootstrap-server localhost:9092 `
    --partitions 1 `
    --replication-factor 1 `
    --if-not-exists

docker exec kafka kafka-topics --create `
    --topic aggregated_clicks `
    --bootstrap-server localhost:9092 `
    --partitions 1 `
    --replication-factor 1 `
    --if-not-exists

Write-Host "Topics:" -ForegroundColor Yellow
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092
Write-Host "[OK] Topics created" -ForegroundColor Green
