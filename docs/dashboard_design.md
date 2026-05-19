# Dashboard Design

## Purpose

This document explains the design of the real-time dashboard.

The dashboard is the business-facing layer of the food delivery real-time data platform.

## Dashboard Role in the Architecture

The dashboard does not read directly from Kafka.

Instead, it reads from PostgreSQL.

This is intentional.

```text
Kafka      → streaming/event transport
Consumers  → processing and aggregation
PostgreSQL → serving layer
Streamlit  → dashboard/user interface
```

This separation is cleaner because the dashboard only needs to query prepared tables.

## Main Dashboard Sections

### 1. Executive Overview

Shows high-level KPIs:

```text
total orders created
total revenue created
payment success count
payment failed count
delivered count
cart abandon count
```

This gives a quick business summary.

### 2. Order Lifecycle Metrics

Shows operational counters:

```text
restaurant accepted count
restaurant rejected count
rider assigned count
picked up count
on the way count
delivered count
delivery failed count
```

This helps monitor the delivery operation.

### 3. Customer App Funnel

Shows customer behaviour metrics:

```text
app opens
restaurant views
menu item views
add to cart
checkout started
orders placed
cart abandons
```

It also shows funnel rates:

```text
view to cart rate
cart to checkout rate
checkout to order rate
cart abandon rate
```

### 4. Latest Order State

Shows recent orders and their latest known lifecycle status.

Useful columns:

```text
order_id
payment_status
restaurant_decision
latest_delivery_status
order_total
updated_at
```

### 5. Latest Customer Sessions

Shows recent app sessions and their latest activity.

Useful columns:

```text
session_id
customer_id
latest_event_type
event_count
latest_event_at
```

### 6. Realtime Alerts

Shows operational alerts.

Example alerts:

```text
Payment failed
Restaurant rejected order
Delivery failed
```

## Dashboard Refresh Behaviour

The dashboard will include a refresh button.

After producing new events and running consumers, click refresh to reload metrics from PostgreSQL.

Later, we can add automatic refresh.

## Why We Use PostgreSQL Queries

The dashboard uses SQL queries because PostgreSQL already has prepared analytics tables.

This keeps dashboard logic simple.

The dashboard should not perform heavy processing.

The consumers should handle processing.

The dashboard should mainly display results.

## Future Enhancements

Later, we can add:

```text
auto-refresh every few seconds
charts by time window
top restaurants
top menu items
delivery time trend
payment failure trend
city-level filters
restaurant-level filters
customer segment filters
alert resolution workflow
```
