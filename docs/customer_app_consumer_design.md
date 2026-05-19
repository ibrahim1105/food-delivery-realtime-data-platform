# Customer App Consumer Design

## Purpose

This document explains the design of the customer app metrics consumer.

The consumer reads customer app behaviour events from Kafka and updates PostgreSQL tables.

## Source Topic

```text
customer_app_events
```

## Producer

```text
customer_app_event_producer.py
```

## Consumer

```text
customer_app_metrics_consumer.py
```

## Events Processed

The consumer processes these event types:

```text
app_open
restaurant_view
menu_item_view
add_to_cart
checkout_started
order_placed
cart_abandon
```

## Consumer Responsibilities

The customer app metrics consumer does four things:

```text
read messages from customer_app_events
parse JSON payloads
update session-level state
increment app event counters
recalculate funnel conversion rates
```

## Why This Is Separate from Order Lifecycle Consumer

The order lifecycle consumer tracks confirmed orders.

The customer app consumer tracks user behaviour before and around order placement.

These are related but different business questions.

### Order lifecycle consumer answers:

```text
How many orders were created?
How many payments failed?
How many orders were delivered?
```

### Customer app consumer answers:

```text
How many users opened the app?
How many viewed restaurants?
How many added items to cart?
How many abandoned carts?
How many completed checkout?
```

## Tables Updated

### `analytics.customer_app_session_state`

One row per session.

Stores:

```text
session_id
customer_id
restaurant_id
menu_item_id
latest_event_type
first_event_at
latest_event_at
event_count
updated_at
```

### `analytics.customer_app_event_metrics`

One row per event metric.

Stores:

```text
metric_name
metric_value
updated_at
```

### `analytics.customer_funnel_metrics`

One row per funnel rate.

Stores:

```text
metric_name
metric_value
updated_at
```

## Conversion Rate Logic

### View to cart rate

```text
add_to_cart_count / restaurant_view_count * 100
```

### Cart to checkout rate

```text
checkout_started_count / add_to_cart_count * 100
```

### Checkout to order rate

```text
order_placed_count / checkout_started_count * 100
```

### Cart abandon rate

```text
cart_abandon_count / add_to_cart_count * 100
```

## Important Design Note

These are simple event-count-based rates.

In a more advanced system, we can calculate session-based funnel rates.

Example:

```text
number of sessions that reached add_to_cart
divided by
number of sessions that reached restaurant_view
```

For this milestone, event-count-based rates are easier and good enough for learning.

## Future Enhancements

Later we can add:

```text
unique active customers
unique sessions
top viewed restaurants
top viewed menu items
cart abandonment by restaurant
customer funnel by city
customer funnel by segment
session-based conversion rates
late event handling
event deduplication
```
