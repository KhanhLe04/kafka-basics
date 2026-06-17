import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer


CUSTOMERS = ["cust-1001", "cust-1002", "cust-1003", "cust-1004"]
RESTAURANTS = ["noodle-house", "taco-lane", "curry-corner", "burger-yard"]
ITEMS = ["pho", "banh-mi", "taco", "green-curry", "cheeseburger", "fries"]


def build_order(producer_id: str) -> dict:
    items = random.sample(ITEMS, k=random.randint(1, 3))
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "order.created",
        "producer_id": producer_id,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "order_id": f"ord-{random.randint(10000, 99999)}",
        "customer_id": random.choice(CUSTOMERS),
        "restaurant_id": random.choice(RESTAURANTS),
        "items": items,
        "total_usd": round(random.uniform(8, 55), 2),
    }


def delivery_report(error, message) -> None:
    if error is not None:
        print(f"delivery failed: {error}")
        return

    print(
        "delivered "
        f"topic={message.topic()} "
        f"partition={message.partition()} "
        f"offset={message.offset()} "
        f"key={message.key().decode('utf-8')}"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish fake food delivery orders.")
    parser.add_argument("--bootstrap-server", default="localhost:9092")
    parser.add_argument("--topic", default="orders")
    parser.add_argument("--count", type=int, default=1)
    parser.add_argument("--sleep", type=float, default=0.3)
    parser.add_argument("--producer-id", default="producer-1")
    args = parser.parse_args()

    producer = Producer({"bootstrap.servers": args.bootstrap_server})

    for _ in range(args.count):
        order = build_order(args.producer_id)
        key = order["customer_id"]
        value = json.dumps(order, separators=(",", ":")).encode("utf-8")

        producer.produce(
            topic=args.topic,
            key=key.encode("utf-8"),
            value=value,
            callback=delivery_report,
        )
        producer.poll(0)
        time.sleep(args.sleep)

    producer.flush()


if __name__ == "__main__":
    main()
