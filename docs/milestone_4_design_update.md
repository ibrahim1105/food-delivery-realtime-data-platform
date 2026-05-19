# Milestone 4 Design Update: Coordinated Lifecycle Producer

## Original Design

Initially, we created separate producers:

```text
order_event_producer.py
payment_event_producer.py
restaurant_event_producer.py
delivery_status_event_producer.py
rider_location_producer.py
customer_app_event_producer.py
```

Each producer independently generated events.

This was useful for testing Kafka topics individually.

## Limitation

Independent producers do not guarantee that the same `order_id` appears across all related topics.

That means payment events may not match order events, and delivery events may not match payment events.

## Improved Design

We added:

```text
coordinated_order_lifecycle_producer.py
```

This producer creates a full order journey using the same `order_id`.

Example:

```text
order_events:
  ORD00000001 → order_created

payment_events:
  ORD00000001 → payment_success

restaurant_events:
  ORD00000001 → restaurant_accepted

delivery_status_events:
  ORD00000001 → rider_assigned
  ORD00000001 → picked_up
  ORD00000001 → delivered
```

## Why This Is More Industry-Like

Real business events are connected.

A single food delivery order passes through multiple systems:

```text
order system
payment gateway
restaurant system
rider system
delivery system
```

Using the same `order_id` across topics allows downstream consumers to reconstruct the full order lifecycle.

## Future Use

This design will help in Milestone 5 when we build consumers for real-time aggregations.

Consumers will be able to calculate:

```text
total orders
successful payments
failed payments
completed deliveries
cancelled orders
orders stuck in lifecycle
average delivery duration
```
