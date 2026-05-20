# Milestone 6B: Rider Metrics Consumer and Dashboard Update

## Objective

The goal of Milestone 6B is to add rider analytics to the real-time food delivery platform.

Currently, the dashboard shows order lifecycle metrics and customer app funnel metrics.

This enhancement adds rider operations metrics such as:

```text
rider location updates
unique riders seen
orders assigned to riders
orders picked up by riders
orders delivered by riders
latest rider state
top riders by delivered orders
```

## Why This Is Needed

Food delivery is not complete without rider visibility.

A real operations team needs to know:

```text
How many riders are active?
Which riders are handling deliveries?
How many orders were assigned?
How many orders were delivered?
Which riders recently sent location updates?
```

## Clean Architecture

We now have three main analytics streams:

### 1. Order lifecycle stream

```text
coordinated_order_lifecycle_producer.py
        ↓
order_events, payment_events, restaurant_events, delivery_status_events
        ↓
order_lifecycle_metrics_consumer.py
        ↓
PostgreSQL
```

### 2. Customer app stream

```text
customer_app_event_producer.py
        ↓
customer_app_events
        ↓
customer_app_metrics_consumer.py
        ↓
PostgreSQL
```

### 3. Rider operations stream

```text
coordinated_order_lifecycle_producer.py
        ↓
rider_location_events and delivery_status_events
        ↓
rider_metrics_consumer.py
        ↓
PostgreSQL
```

## Kafka Topics Used

The rider metrics consumer reads from:

```text
rider_location_events
delivery_status_events
```

## PostgreSQL Tables Created

### 1. `analytics.rider_realtime_state`

Stores the latest known rider state.

Example columns:

```text
rider_id
current_order_id
latest_delivery_status
latest_latitude
latest_longitude
latest_speed_kmph
last_location_at
last_delivery_event_at
updated_at
```

### 2. `analytics.rider_metrics`

Stores rider-level metric counters.

Example metrics:

```text
rider_location_update_count
unique_riders_seen
rider_assigned_count
rider_picked_up_count
rider_on_the_way_count
rider_delivered_count
```

### 3. `analytics.rider_delivery_summary`

Stores delivery counts by rider.

Example columns:

```text
rider_id
assigned_count
picked_up_count
on_the_way_count
delivered_count
delivery_failed_count
updated_at
```

## Dashboard Update

The Streamlit dashboard will get a new tab:

```text
Rider Operations
```

This tab will show:

```text
total unique riders seen
rider location updates
orders assigned to riders
orders delivered by riders
latest rider states
top riders by delivered orders
```

## Completion Criteria

Milestone 6B is complete when:

```text
rider metrics tables are created
rider_metrics_consumer.py starts successfully
consumer reads rider_location_events and delivery_status_events
PostgreSQL rider metrics update
dashboard shows Rider Operations tab
latest rider state table shows data
top riders table shows delivered counts
```
