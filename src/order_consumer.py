import argparse
import json

from confluent_kafka import Consumer, KafkaException


def main() -> None:
    parser = argparse.ArgumentParser(description="Consume food delivery orders.")
    parser.add_argument("--bootstrap-server", default="localhost:9092")
    parser.add_argument("--topic", default="orders")
    parser.add_argument("--group", default="kitchen-service")
    parser.add_argument("--from-beginning", action="store_true")
    parser.add_argument("--max-messages", type=int)
    args = parser.parse_args()

    consumer = Consumer(
        {
            "bootstrap.servers": args.bootstrap_server,
            "group.id": args.group,
            "auto.offset.reset": "earliest" if args.from_beginning else "latest",
            "enable.auto.commit": True,
        }
    )

    consumer.subscribe([args.topic])
    print(f"listening topic={args.topic} group={args.group}")
    consumed = 0

    try:
        while True:
            message = consumer.poll(timeout=1.0)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())

            key = message.key().decode("utf-8") if message.key() else None
            order = json.loads(message.value().decode("utf-8"))

            print(
                f"topic={message.topic()} "
                f"partition={message.partition()} "
                f"offset={message.offset()} "
                f"key={key} "
                f"producer={order.get('producer_id')} "
                f"order_id={order['order_id']} "
                f"restaurant={order['restaurant_id']} "
                f"total=${order['total_usd']}"
            )
            consumed += 1
            if args.max_messages is not None and consumed >= args.max_messages:
                break
    except KeyboardInterrupt:
        print("stopping consumer")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
