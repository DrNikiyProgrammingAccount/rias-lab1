Write-Host "Redis top_products:" -ForegroundColor Yellow
docker exec redis redis-cli HGETALL top_products
