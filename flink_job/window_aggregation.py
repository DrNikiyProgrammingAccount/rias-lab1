"""
PyFlink job for 5-minute tumbling window aggregation of clicks.

NOTE: PyFlink is hard to run natively on Windows.
Use stream_processor/aggregator.py (faust) instead.

If you still want PyFlink:
1. Install JDK 11
2. pip install apache-flink==1.18.0
3. Download flink-sql-connector-kafka JAR
4. Set FLINK_KAFKA_JAR env variable
"""
import os
import sys
import logging

logging.basicConfig(stream=sys.stdout, level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_CONNECTOR_JAR = os.environ.get(
    "FLINK_KAFKA_JAR",
    "file:///opt/flink/lib/flink-sql-connector-kafka-3.0.2-1.18.jar",
)


def main():
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.table import StreamTableEnvironment

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    env.add_jars(KAFKA_CONNECTOR_JAR)

    t_env = StreamTableEnvironment.create(env)

    t_env.execute_sql(\"\"\"
        CREATE TABLE clicks (
            product_id   INT,
            category     STRING,
            user_id      INT,
            	imestamp  BIGINT,
            event_time AS TO_TIMESTAMP_LTZ(	imestamp, 3),
            WATERMARK FOR event_time AS event_time - INTERVAL '10' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'clicks',
            'properties.bootstrap.servers' = 'localhost:9092',
            'properties.group.id' = 'flink-aggregator',
            'scan.startup.mode' = 'latest-offset',
            'format' = 'json'
        )
    \"\"\")

    t_env.execute_sql(\"\"\"
        CREATE TABLE aggregated_clicks (
            product_id   INT,
            click_count  BIGINT,
            window_start TIMESTAMP(3),
            window_end   TIMESTAMP(3)
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'aggregated_clicks',
            'properties.bootstrap.servers' = 'localhost:9092',
            'format' = 'json'
        )
    \"\"\")

    t_env.execute_sql(\"\"\"
        INSERT INTO aggregated_clicks
        SELECT
            product_id,
            COUNT(*) AS click_count,
            TUMBLE_START(event_time, INTERVAL '5' MINUTE) AS window_start,
            TUMBLE_END(event_time, INTERVAL '5' MINUTE)   AS window_end
        FROM clicks
        GROUP BY
            product_id,
            TUMBLE(event_time, INTERVAL '5' MINUTE)
    \"\"\")

    logger.info("Flink job submitted: Click Aggregation (5-min tumbling window)")


if __name__ == "__main__":
    main()
