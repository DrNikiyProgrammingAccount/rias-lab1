# Domain: Clickstream

## Data Product: Click Events

**Owner:** Data Engineering Team
**SLA:** Data available within 5 minutes of click event
**Update:** Real-time (Kafka) + batch (every 10 min via Airflow)

### Schema

| Field       | Type   | Description                |
|-------------|--------|----------------------------|
| product_id  | INT    | Product ID                 |
| category    | STRING | Product category           |
| user_id     | INT    | User ID                    |
| timestamp   | BIGINT | Click time (epoch millis)  |
| event_type  | STRING | Event type (click)         |

### Data Locations

- **Streaming:** Kafka topic `clicks`
- **Batch (BigQuery):** `raw.clicks`
- **Aggregates:** Kafka topic `aggregated_clicks`

### Tags

`clickstream`, `real-time`, `user-behavior`
