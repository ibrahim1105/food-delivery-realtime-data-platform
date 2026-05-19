# Milestone 5B: Customer App Metrics Consumer

## Objective

The goal of this enhancement is to build a Kafka consumer for customer app behaviour events before moving to the dashboard milestone.

This consumer reads from:

```text
customer_app_events
```

and writes aggregated funnel metrics into PostgreSQL.

## Why This Consumer Is Needed

The order lifecycle consumer measures confirmed order activity.

The customer app consumer measures user behaviour before an order is placed.

For example:

```text
app_open
restaurant_view
menu_item_view
add_to_cart
checkout_started
order_placed
cart_abandon
```

This helps us understand the customer funnel.

## Clean Architecture Going Forward

We now use two main event streams.

### 1. Order lifecycle stream

```text
coordinated_order_lifecycle_producer.py
        ↓
order_events
payment_events
restaurant_events
delivery_status_events
rider_location_events
        ↓
order_lifecycle_metrics_consumer.py
```

### 2. Customer app stream

```text
customer_app_event_producer.py
        ↓
customer_app_events
        ↓
customer_app_metrics_consumer.py
```

This is clean because confirmed order operations and browsing/app behaviour are different business domains.

## Metrics Calculated

The customer app metrics consumer calculates:

```text
app_open_count
restaurant_view_count
menu_item_view_count
add_to_cart_count
checkout_started_count
order_placed_count
cart_abandon_count
```

It also calculates derived conversion rates:

```text
view_to_cart_rate
cart_to_checkout_rate
checkout_to_order_rate
cart_abandon_rate
```

## Tables Created

This enhancement creates three PostgreSQL tables.

### 1. `analytics.customer_app_event_metrics`

Stores counts for each app event type.

### 2. `analytics.customer_funnel_metrics`

Stores calculated conversion rates.

### 3. `analytics.customer_app_session_state`

Stores latest known state for each app session.

## Why Session State Is Useful

A customer journey happens inside a session.

Example:

```text
SESS00000001 → app_open
SESS00000001 → restaurant_view
SESS00000001 → menu_item_view
SESS00000001 → add_to_cart
SESS00000001 → checkout_started
SESS00000001 → order_placed
```

The session state table stores the latest event for each session.

## Completion Criteria

This enhancement is complete when:

```text
customer app metrics tables are created
customer_app_metrics_consumer.py starts successfully
customer_app_event_producer.py sends events
consumer reads customer_app_events
PostgreSQL app metrics update
PostgreSQL funnel rates update
session state table updates
```
