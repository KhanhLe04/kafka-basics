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
uv run python src/order_consumer.py
```

Open another terminal and publish orders:

```bash
uv run python src/order_producer.py --count 10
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

```mermaid
flowchart LR
  producer1[Producer 1] --> topic
  producer2[Producer 2] --> topic

  subgraph kafka[Kafka broker]
    topic[Topic: orders]
    topic --> p0[Partition 0]
    topic --> p1[Partition 1]
    topic --> p2[Partition 2]
  end

  subgraph kitchen[Consumer group: kitchen-service]
    kitchen1[Consumer A]
    kitchen2[Consumer B]
  end

  subgraph analytics[Consumer group: analytics-service]
    analytics1[Consumer C]
  end

  p0 --> kitchen1
  p1 --> kitchen2
  p2 --> kitchen2

  p0 --> analytics1
  p1 --> analytics1
  p2 --> analytics1
```

The message is persisted once in a partition. It is not copied into consumer
groups. Each group keeps its own offset, and Kafka assigns partitions to the
consumers inside that group.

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

### 6. One Broker, Two Producers, Two Consumers

This is the scenario worth testing because it exposes the beginner trap.

You have:

- 1 broker: the Docker Kafka container.
- 1 topic: `orders`.
- 2 producers: both write to `orders`.
- 2 consumers: behavior depends on their consumer group.

If both consumers use the same group, they do not both get every message. Kafka
splits partitions across consumers in that group. That is load balancing.

If both consumers use different groups, they both get every message. Kafka stores
the data in the topic, and each group tracks its own offsets.

For a clean result, reset Kafka data before this experiment:

```bash
docker compose down -v
docker compose up -d
docker exec kafka-basics-kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic orders \
  --partitions 3 \
  --replication-factor 1
```

Start consumer A in one terminal:

```bash
uv run python src/order_consumer.py \
  --group kitchen-service \
  --from-beginning \
  --max-messages 20
```

Start consumer B in another terminal with a different group:

```bash
uv run python src/order_consumer.py \
  --group analytics-service \
  --from-beginning \
  --max-messages 20
```

Start producer 1 in a third terminal:

```bash
uv run python src/order_producer.py \
  --producer-id producer-1 \
  --count 10 \
  --sleep 0.2
```

Start producer 2 in a fourth terminal:

```bash
uv run python src/order_producer.py \
  --producer-id producer-2 \
  --count 10 \
  --sleep 0.2
```

Both consumers should print 20 events total: 10 from `producer-1` and 10 from
`producer-2`.

Now test the opposite behavior. Stop both consumers and start two consumers with
the same group:

```bash
uv run python src/order_consumer.py --group shared-workers
```

```bash
uv run python src/order_consumer.py --group shared-workers
```

Publish more orders:

```bash
uv run python src/order_producer.py --producer-id producer-1 --count 10
uv run python src/order_producer.py --producer-id producer-2 --count 10
```

This time the two consumers share the work. If you expected both to receive all
messages while using the same group, that mental model is trash. Same group means
competing workers. Different groups means independent subscribers.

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
