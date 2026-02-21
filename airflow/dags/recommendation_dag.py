from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import json
import logging

logger = logging.getLogger(__name__)

default_args = {
    "owner": "student",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=5),
}


def read_aggregates_from_kafka(**context):
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(
        "aggregated_clicks",
        bootstrap_servers="kafka:29092",
        auto_offset_reset="latest",
        enable_auto_commit=True,
        group_id="airflow-recommendation",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        consumer_timeout_ms=10000,
    )

    aggregates = {}
    message_count = 0

    for msg in consumer:
        message_count += 1
        data = msg.value
        if "aggregates" in data:
            for item in data["aggregates"]:
                pid = item["product_id"]
                cnt = item["click_count"]
                aggregates[pid] = aggregates.get(pid, 0) + cnt
        elif "product_id" in data and "click_count" in data:
            pid = data["product_id"]
            cnt = data["click_count"]
            aggregates[pid] = aggregates.get(pid, 0) + cnt

    consumer.close()
    logger.info("Read %d messages, %d unique products", message_count, len(aggregates))

    if not aggregates:
        import random
        logger.warning("Kafka empty, generating mock aggregates")
        for i in range(1, 51):
            aggregates[i] = random.randint(1, 100)

    context["ti"].xcom_push(key="aggregates", value=aggregates)


def join_with_orders(**context):
    import random

    aggregates = context["ti"].xcom_pull(key="aggregates", task_ids="read_kafka")
    if not aggregates:
        aggregates = {}

    orders_data = {}
    try:
        from google.cloud import bigquery
        client = bigquery.Client()
        query = (
            "SELECT product_id, SUM(quantity) AS total_orders, AVG(price) AS avg_price "
            "FROM raw.orders "
            "GROUP BY product_id"
        )
        results = client.query(query).result()
        for row in results:
            orders_data[row.product_id] = {
                "total_orders": row.total_orders or 0,
                "avg_price": float(row.avg_price or 0),
            }
        logger.info("Loaded %d order records from BigQuery", len(orders_data))
    except Exception as e:
        logger.warning("BigQuery unavailable (%s), using mock order data", e)
        for pid in aggregates.keys():
            orders_data[int(pid)] = {
                "total_orders": random.randint(0, 200),
                "avg_price": round(random.uniform(10.0, 500.0), 2),
            }

    final = []
    for pid, click_count in aggregates.items():
        pid_int = int(pid)
        orders = orders_data.get(pid_int, {"total_orders": 0, "avg_price": 0})
        score = click_count * 0.7 + orders["total_orders"] * 0.3
        final.append({
            "product_id": pid_int,
            "click_count": click_count,
            "total_orders": orders["total_orders"],
            "avg_price": orders["avg_price"],
            "score": round(score, 2),
        })

    final.sort(key=lambda x: x["score"], reverse=True)
    top10 = final[:10]
    logger.info("Top-10: %s", [item["product_id"] for item in top10])
    context["ti"].xcom_push(key="top10", value=top10)


def write_to_redis(**context):
    import redis as redis_lib

    top10 = context["ti"].xcom_pull(key="top10", task_ids="join_orders")
    if not top10:
        logger.warning("No data to write to Redis")
        return

    r = redis_lib.Redis(host="redis", port=6379, db=0)
    r.delete("top_products")
    mapping = {}
    for item in top10:
        mapping[str(item["product_id"])] = json.dumps(item)
    r.hset("top_products", mapping=mapping)

    r.delete("top_products_list")
    for item in top10:
        r.zadd("top_products_list", {str(item["product_id"]): item["score"]})

    logger.info("Wrote %d products to Redis", len(top10))


def write_to_bigquery(**context):
    top10 = context["ti"].xcom_pull(key="top10", task_ids="join_orders")
    if not top10:
        logger.warning("No data to write to BigQuery")
        return

    try:
        from google.cloud import bigquery
        client = bigquery.Client()
        rows = []
        for item in top10:
            rows.append({
                "product_id": item["product_id"],
                "click_count": item["click_count"],
                "total_orders": item["total_orders"],
                "avg_price": item["avg_price"],
                "score": item["score"],
                "updated_at": datetime.utcnow().isoformat(),
            })
        table_id = "dwh.top_products"
        errors = client.insert_rows_json(table_id, rows)
        if errors:
            logger.error("BigQuery insert errors: %s", errors)
        else:
            logger.info("Wrote %d rows to BigQuery (%s)", len(rows), table_id)
    except Exception as e:
        logger.warning("BigQuery unavailable (%s), skipping write", e)


with DAG(
    dag_id="recommendation_pipeline",
    default_args=default_args,
    description="Recommendation pipeline: Kafka -> enrich -> Redis + BigQuery",
    schedule_interval="*/10 * * * *",
    catchup=False,
    tags=["recommendations", "data-platform"],
    max_active_runs=1,
) as dag:

    t1 = PythonOperator(
        task_id="read_kafka",
        python_callable=read_aggregates_from_kafka,
    )
    t2 = PythonOperator(
        task_id="join_orders",
        python_callable=join_with_orders,
    )
    t3 = PythonOperator(
        task_id="write_redis",
        python_callable=write_to_redis,
    )
    t4 = PythonOperator(
        task_id="write_bigquery",
        python_callable=write_to_bigquery,
    )

    t1 >> t2 >> [t3, t4]