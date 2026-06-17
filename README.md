# Kafka Basics

Hands-on Kafka lab using a real-life order stream.

The example is intentionally small: a food delivery app publishes `order.created`
events, and one or more consumers process those events. This is enough to learn
the core Kafka concepts without drowning in enterprise fluff.

## What You Will Learn

- Broker: the Kafka server that stores and serves events.
- Topic: a named stream of events, such as `orders`.
- Partition: a shard of a topic. More partitions allow more parallel consumers.
- Key: a value Kafka uses to choose the partition for a message.
- Offset: the position of a message inside one partition.
- Consumer group: consumers sharing work from the same topic.
- Retention: Kafka keeps events for a period, even after they are consumed.

## Prerequisites

- Docker Desktop
- Python 3.10+
- uv

Install dependencies:

```bash
uv sync
```

Start Kafka:

```bash
docker compose up -d
```

Create the topic:

```bash
docker exec kafka-basics-kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic orders \
  --partitions 3 \
  --replication-factor 1
```

Check the topic:

```bash
docker exec kafka-basics-kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic orders
```

## Run The Example

Open one terminal and start a consumer:

```bash
uv run src/order_consumer.py
```

Open another terminal and publish orders:

```bash
uv run src/order_producer.py --count 10
```

You should see the consumer print events with topic, partition, offset, key, and
order data.

## Experiments

### 1. Topic And Messages

Run the producer several times:

```bash
uv run python src/order_producer.py --count 5
```

Kafka stores each event in the `orders` topic. Unlike a normal HTTP request, the
producer and consumer do not need to run at the same time. Kafka sits between
them as durable event storage.

### 2. Partitions And Keys

This producer uses `customer_id` as the message key. Kafka sends the same key to
the same partition, which preserves order for that customer.

That matters. If customer `cust-1001` creates three orders, their relative order
is stable within one partition. Kafka does not promise global ordering across the
whole topic. Expecting total ordering across all orders is a beginner mistake.

### 3. Consumer Groups

Start two consumers in two terminals with the same group:

```bash
uv run python src/order_consumer.py --group kitchen-service
```

Because the topic has three partitions, Kafka can split partitions across the
consumers. This is how Kafka scales processing.

Now start a consumer with a different group:

```bash
uv run python src/order_consumer.py --group analytics-service
```

Different groups each receive their own copy of the stream. Same group means
shared work. Different group means independent work.

### 4. Offsets

Stop a consumer, publish more orders, then start it again with the same group.
It should continue from its committed offset instead of rereading everything.

Use a new group name to read from the beginning:

```bash
uv run python src/order_consumer.py --group first-time-reader --from-beginning
```

Offsets are not message IDs. They are positions per partition.

### 5. Retention

Kafka does not delete an event just because a consumer read it. Events remain
until the topic retention policy removes them. That is why multiple independent
systems can consume the same topic at their own pace.

## Useful Kafka Commands

List topics:

```bash
docker exec kafka-basics-kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --list
```

See consumer groups:

```bash
docker exec kafka-basics-kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --list
```

Describe a group:

```bash
docker exec kafka-basics-kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group kitchen-service
```

Read messages with Kafka's console consumer:

```bash
docker exec kafka-basics-kafka-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --from-beginning \
  --property print.key=true \
  --property key.separator=" | "
```

Stop everything:

```bash
docker compose down
```

Delete Kafka data and start clean:

```bash
docker compose down -v
```

## Mental Model

Kafka is not a queue in the simple "one message disappears after one worker reads
it" sense. Kafka is a distributed commit log:

1. Producers append events to topics.
2. Topics are split into partitions.
3. Each partition is an ordered log.
4. Consumers track their own offsets.
5. Consumer groups decide how work is shared.

If you only remember one thing, remember this: Kafka stores facts that happened,
and consumers decide what to do with those facts.
