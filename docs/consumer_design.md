# Kafka Consumer Design

## Purpose

This document explains how the Kafka consumer is designed for real-time food delivery aggregations.

The consumer reads lifecycle events from Kafka and updates PostgreSQL tables.

---

## Why One Main Consumer First?

For this milestone, we use one main consumer:

```text
order_lifecycle_metrics_consumer.py
```

It reads from multiple topics:

```text
order_events
payment_events
restaurant_events
delivery_status_events
```

This is simpler and easier to understand than creating many separate consumers immediately.

Later, we can split consumers by domain if needed.

---

## Consumer Responsibilities

The consumer is responsible for:

```text
reading Kafka messages
parsing JSON events
identifying the event topic
updating order lifecycle state
updating live metrics
creating simple alerts
committing Kafka offsets
```

---

## Topics Consumed

| Topic | Purpose |
|---|---|
| `order_events` | New orders created |
| `payment_events` | Payment success/failure |
| `restaurant_events` | Restaurant acceptance/rejection |
| `delivery_status_events` | Rider assignment and delivery status |

---

## Tables Updated

### `analytics.order_lifecycle_state`

This table stores the latest state of every order.

It helps answer:

```text
Which orders were created?
Which orders have successful payments?
Which orders were rejected by restaurants?
Which orders were delivered?
Which orders are still in progress?
```

---

### `analytics.live_order_metrics`

This table stores simple aggregated counters.

It helps answer:

```text
How many orders have been created?
How many payments succeeded?
How many payments failed?
How many orders were delivered?
What is total created revenue?
```

---

### `monitoring.realtime_alerts`

This table stores simple alerts.

Example alerts:

```text
Payment failed
Restaurant rejected order
Delivery failed
```

---

## Event Processing Logic

### When an `order_created` event arrives

The consumer:

```text
inserts or updates order_lifecycle_state
increments total_orders_created
adds order_total to total_revenue_created
```

---

### When a payment event arrives

If payment succeeds:

```text
updates payment_status = success
increments payment_success_count
```

If payment fails:

```text
updates payment_status = failed
increments payment_failed_count
creates payment failure alert
```

---

### When a restaurant event arrives

If restaurant accepts:

```text
updates restaurant_decision = accepted
increments restaurant_accepted_count
```

If restaurant rejects:

```text
updates restaurant_decision = rejected
increments restaurant_rejected_count
creates restaurant rejection alert
```

---

### When a delivery status event arrives

The consumer updates the latest delivery status.

For example:

```text
rider_assigned
picked_up
on_the_way
delivered
delivery_failed
```

It also increments the corresponding metric.

---

## Why We Store State and Metrics Separately

State table:

```text
one row per order
```

Metrics table:

```text
one row per metric
```

Both are useful.

The state table helps with detailed investigation.

The metrics table is easier for dashboards.

---

## Idempotency Note

In this simple milestone, if the same event is processed twice, metric counters may increase twice.

That is acceptable for the first consumer milestone.

Later, we can improve this by adding an event log table with `event_id` uniqueness to avoid double counting.

That will be a future reliability enhancement.

---

## Future Enhancements

Later improvements can include:

```text
event deduplication
dead-letter queue
dirty event validation
consumer error handling table
separate consumers by domain
windowed aggregations
Spark Structured Streaming
dashboard auto-refresh
alert severity logic
```
