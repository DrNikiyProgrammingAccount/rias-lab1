import json
import random
from datetime import datetime, timedelta


def generate_orders(count=500):
    orders = []
    for i in range(1, count + 1):
        order_date = datetime.now() - timedelta(days=random.randint(0, 90))
        orders.append({
            "order_id": i,
            "product_id": random.randint(1, 100),
            "quantity": random.randint(1, 10),
            "price": round(random.uniform(5.0, 500.0), 2),
            "order_date": order_date.isoformat(),
        })
    return orders


if __name__ == "__main__":
    orders = generate_orders()
    with open("orders_seed.json", "w") as f:
        for order in orders:
            f.write(json.dumps(order) + "\n")
    print(f"Generated {len(orders)} orders -> orders_seed.json")
    print("To load into BigQuery:")
    print("  bq load --source_format=NEWLINE_DELIMITED_JSON raw.orders orders_seed.json")
