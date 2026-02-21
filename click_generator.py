import json
import time
import random
import sys
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

TOPIC = "clicks"
BOOTSTRAP_SERVERS = "localhost:9092"

PRODUCTS = [
    {"id": i, "category": f"cat_{i % 5}", "name": f"Product_{i}"}
    for i in range(1, 101)
]


def create_producer(max_retries=10, retry_delay=3.0):
    for attempt in range(1, max_retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
            )
            print(f"[OK] Kafka connected (attempt {attempt})")
            return producer
        except NoBrokersAvailable:
            print(f"[WAIT] Kafka not ready, attempt {attempt}/{max_retries}...")
            time.sleep(retry_delay)
    print("[ERROR] Could not connect to Kafka")
    sys.exit(1)


def generate_click():
    product = random.choice(PRODUCTS)
    return {
        "event_type": "click",
        "product_id": product["id"],
        "category": product["category"],
        "user_id": random.randint(1000, 9999),
        "timestamp": int(time.time() * 1000),
    }


def main():
    producer = create_producer()
    print(f"Click generator started. Topic: {TOPIC}")
    print("Press Ctrl+C to stop.\n")
    count = 0
    try:
        while True:
            click = generate_click()
            producer.send(TOPIC, value=click)
            count += 1
            if count % 10 == 0:
                print(f"  Sent {count} clicks | last: product_id={click['product_id']}")
            time.sleep(random.uniform(0.1, 0.5))
    except KeyboardInterrupt:
        print(f"\nStopped. Total sent: {count}")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
