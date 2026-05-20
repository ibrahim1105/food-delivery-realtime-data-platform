# Rider Metrics Consumer Design

## Purpose

This document explains the rider metrics consumer design.

The consumer reads rider-related Kafka events and writes rider analytics into PostgreSQL.

## Source Topics

```text
rider_location_events
delivery_status_events
```

## Why Two Topics?

Rider operations are represented by two types of events.

### `rider_location_events`

These events tell us where a rider is.

Example:

```json
{
  "event_type": "rider_location_update",
  "order_id": "ORD00000001",
  "rider_id": "RID000001",
  "latitude": 25.2048,
  "longitude": 55.2708,
  "speed_kmph": 35.2
}
```

### `delivery_status_events`

These events tell us what the rider is doing with an order.

Example:

```json
{
  "event_type": "delivery_status_update",
  "order_id": "ORD00000001",
  "rider_id": "RID000001",
  "delivery_status": "picked_up"
}
```

## Consumer Responsibilities

The rider metrics consumer does the following:

```text
read rider-related Kafka messages
parse JSON events
update latest rider state
increment global rider metrics
update per-rider delivery summary
commit Kafka offsets
```

## Tables Updated

### `analytics.rider_realtime_state`

One row per rider.

This table stores the latest known rider state.

### `analytics.rider_metrics`

One row per metric.

This table stores simple global rider metrics.

### `analytics.rider_delivery_summary`

One row per rider.

This table stores rider-level counts.

## Metric Logic

### For rider location events

The consumer:

```text
updates latest latitude/longitude
updates latest speed
updates current order_id
increments rider_location_update_count
tracks unique rider seen
```

### For delivery status events

The consumer:

```text
updates latest delivery status
updates current order_id
increments status-specific metrics
updates rider delivery summary
```

## Why This Is Separate from Order Lifecycle Consumer

The order lifecycle consumer focuses on order-level metrics.

The rider consumer focuses on rider-level operational visibility.

This separation is cleaner because each consumer has one business responsibility.

## Future Enhancements

Later, we can add:

```text
average rider speed
rider idle time
estimated delivery distance
rider heatmap
rider utilisation rate
late delivery alerts
location anomaly alerts
top riders by completed deliveries
rider performance by city
```
