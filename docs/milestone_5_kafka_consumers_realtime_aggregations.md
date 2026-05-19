# Milestone 5: Kafka Consumers for Real-Time Aggregations

## Objective

The goal of Milestone 5 is to build Kafka consumers that read food delivery events from Kafka topics and create real-time metrics in PostgreSQL.

In simple terms:

```text
Kafka topics contain live events
        ↓
Kafka consumer reads those events
        ↓
Consumer updates PostgreSQL metric tables
        ↓
Dashboard can later read those metrics
```

This is where our project starts becoming a real-time analytics platform.

---

## Why Kafka Consumers Matter

In Milestone 4, we created producers.

Producers write events into Kafka.

In Milestone 5, we create consumers.

Consumers read events from Kafka and do something useful with them.

For example:

```text
order_created event comes in
        ↓
consumer reads it
        ↓
consumer increases total_orders_created
        ↓
consumer adds order_total to total_revenue_created
```

Without consumers, Kafka only stores messages. Consumers are what turn those messages into business value.

---

## Producer vs Consumer

### Producer

Writes messages to Kafka.

Example:

```text
coordinated_order_lifecycle_producer.py
```

### Consumer

Reads messages from Kafka.

Example:

```text
order_lifecycle_metrics_consumer.py
```

---

## What This Milestone Builds

We will build a real-time order lifecycle metrics consumer.

It will subscribe to these Kafka topics:

```text
order_events
payment_events
restaurant_events
delivery_status_events
```

It will process events from the coordinated lifecycle producer and update PostgreSQL tables.

---

## Why We Use the Coordinated Lifecycle Producer

Earlier, separate producers generated unrelated events.

Now we use the coordinated lifecycle producer where the same `order_id` flows through:

```text
order_created
payment_success / payment_failed
restaurant_accepted / restaurant_rejected
rider_assigned
picked_up
on_the_way
delivered
```

This allows the consumer to build meaningful order-level state and metrics.

---

## PostgreSQL Tables Used

This milestone creates three main tables.

### 1. `analytics.order_lifecycle_state`

Stores the latest known state of each order.

Example:

```text
order_id
customer_id
restaurant_id
rider_id
order_total
payment_status
restaurant_decision
latest_delivery_status
created_at
payment_at
restaurant_at
rider_assigned_at
picked_up_at
delivered_at
updated_at
```

This table tells us where each order currently stands.

---

### 2. `analytics.live_order_metrics`

Stores aggregated real-time metrics.

Example metrics:

```text
total_orders_created
total_revenue_created
payment_success_count
payment_failed_count
restaurant_accepted_count
restaurant_rejected_count
rider_assigned_count
picked_up_count
on_the_way_count
delivered_count
```

This table is simple and dashboard-friendly.

---

### 3. `monitoring.realtime_alerts`

Stores simple operational alerts.

Example alert:

```text
Payment failed for order ORD00000025
```

Later, the dashboard will display these alerts.

---

## Real-Time Aggregations Covered

This milestone calculates:

```text
total orders created
total revenue created
successful payments
failed payments
restaurant accepted orders
restaurant rejected orders
rider assigned orders
picked up orders
orders on the way
delivered orders
```

These are basic but powerful operational metrics.

---

## Consumer Group

Kafka consumers usually run inside a consumer group.

In this milestone, our consumer group is:

```text
food_delivery_order_lifecycle_metrics_group
```

A consumer group allows Kafka to track which messages have already been read.

This means if the consumer stops and starts again, Kafka can continue from the last committed offset.

---

## Offset Concept in Simple Words

An offset is like a message number inside a Kafka partition.

Example:

```text
order_events partition 0:
offset 0 → first message
offset 1 → second message
offset 2 → third message
```

Consumers use offsets to know what they have already processed.

---

## Important Design Decision

This consumer writes processed results to PostgreSQL.

Kafka remains the streaming layer.

PostgreSQL becomes the serving layer.

That means:

```text
Kafka      → live event transport
Consumer   → processing/aggregation logic
PostgreSQL → metrics and dashboard tables
```

This is a common real-time architecture pattern.

---

## Files Created in This Milestone

```text
sql/create_realtime_metrics_tables.sql
src/utils/postgres_connection.py
src/consumers/order_lifecycle_metrics_consumer.py
docs/milestone_5_kafka_consumers_realtime_aggregations.md
docs/consumer_design.md
docs/milestone_5_runbook.md
```

---

## Required Python Packages

Before running the consumer, install:

```bash
python -m pip install confluent-kafka sqlalchemy psycopg2-binary python-dotenv
```

If your system uses `python3`:

```bash
python3 -m pip install confluent-kafka sqlalchemy psycopg2-binary python-dotenv
```

This avoids missing package errors.

---

## High-Level Flow

```text
coordinated_order_lifecycle_producer.py
        ↓
Kafka topics
        ↓
order_lifecycle_metrics_consumer.py
        ↓
PostgreSQL analytics and monitoring tables
```

---

## Completion Criteria

Milestone 5 is complete when:

```text
PostgreSQL metric tables are created
Kafka consumer starts successfully
Coordinated producer sends lifecycle events
Consumer reads those events
PostgreSQL live metrics update
order_lifecycle_state table updates
alerts are inserted for failed payments or rejected restaurants
```
