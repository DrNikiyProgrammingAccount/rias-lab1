import json
import time
from collections import defaultdict
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable

BOOTSTRAP_SERVERS = "localhost:9092"
INPUT_TOPIC = "clicks"
OUTPUT_TOPIC = "aggregated_clicks"
WINDOW_SECONDS = 300
PUBLISH_INTERVAL = 30  # публикуем каждые 30 секунд (было 60)


def create_consumer(max_retries=15, retry_delay=3.0):
    for attempt in range(1, max_retries + 1):
        try:
            consumer = KafkaConsumer(
                INPUT_TOPIC,
                bootstrap_servers=BOOTSTRAP_SERVERS,
                auto_offset_reset="earliest",  # читаем ВСЕ сообщения, не только новые
                enable_auto_commit=True,
                group_id="stream-aggregator-v2",  # новый group_id чтобы начать с начала
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            )
            print(f"[OK] Consumer connected (attempt {attempt})")
            return consumer
        except NoBrokersAvailable:
            print(f"[WAIT] Kafka not ready, attempt {attempt}/{max_retries}...")
            time.sleep(retry_delay)
    raise RuntimeError("Could not connect to Kafka")


def create_producer():
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def main():
    print("=" * 50)
    print("Stream Processor: Click Aggregator")
    print(f"  Input:  {INPUT_TOPIC}")
    print(f"  Output: {OUTPUT_TOPIC}")
    print(f"  Window: {WINDOW_SECONDS}s")
    print(f"  Publish interval: {PUBLISH_INTERVAL}s")
    print("=" * 50)

    consumer = create_consumer()
    producer = create_producer()

    counts = defaultdict(int)
    window_start = time.time()
    last_publish = time.time()
    total_clicks = 0

    print("\nListening for clicks... (Ctrl+C to stop)\n")

    try:
        while True:
            # poll с таймаутом 1 секунда
            raw_messages = consumer.poll(timeout_ms=1000)

            for tp, messages in raw_messages.items():
                for msg in messages:
                    data = msg.value
                    product_id = data.get("product_id")
                    if product_id is not None:
                        counts[product_id] += 1
                        total_clicks += 1

            if total_clicks > 0 and total_clicks % 50 == 0:
                print(f"  Total processed: {total_clicks} clicks, {len(counts)} products")

            now = time.time()

            # Сброс окна каждые 5 минут
            if now - window_start >= WINDOW_SECONDS:
                print("[WINDOW] Reset (5-min window expired)")
                counts.clear()
                window_start = now

            # Публикация агрегатов
            if now - last_publish >= PUBLISH_INTERVAL:
                if counts:
                    result = {
                        "window_end": int(now * 1000),
                        "aggregates": [
                            {"product_id": pid, "click_count": cnt}
                            for pid, cnt in sorted(
                                counts.items(), key=lambda x: x[1], reverse=True
                            )
                        ],
                    }
                    producer.send(OUTPUT_TOPIC, value=result)
                    producer.flush()

                    n = len(result["aggregates"])
                    top3 = result["aggregates"][:3]
                    top3_str = ", ".join(
                        f"pid={a['product_id']}({a['click_count']})"
                        for a in top3
                    )
                    print(f"[AGG] Published {n} aggregates | top-3: {top3_str}")
                else:
                    print(f"[AGG] No clicks yet, nothing to publish")
                last_publish = now

    except KeyboardInterrupt:
        print(f"\nStopped. Total clicks processed: {total_clicks}")
    finally:
        consumer.close()
        producer.close()


if __name__ == "__main__":
    main()