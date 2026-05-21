# Milestone 7: SQL Views / Serving Layer

## Objective

The goal of Milestone 7 is to create a clean PostgreSQL serving layer using SQL views.

Right now, the dashboard reads directly from multiple analytics tables. That works, but it is not the cleanest professional design.

In this milestone, we create dashboard-ready SQL views such as:

```text
analytics.vw_executive_summary
analytics.vw_order_operations
analytics.vw_customer_funnel_summary
analytics.vw_rider_operations_summary
analytics.vw_latest_order_states
analytics.vw_latest_customer_sessions
analytics.vw_latest_rider_states
analytics.vw_top_riders_by_deliveries
analytics.vw_realtime_alerts
```

The dashboard can then read from views instead of directly querying many raw metric tables.

## Why SQL Views Matter

A SQL view is like a saved query.

Instead of writing the same SQL again and again, we create a view once and reuse it.

Example:

```sql
CREATE VIEW analytics.vw_executive_summary AS
SELECT ...
```

Then the dashboard can simply run:

```sql
SELECT * FROM analytics.vw_executive_summary;
```

This keeps the dashboard cleaner.

## Current Dashboard Design

Currently, the dashboard reads from tables like:

```text
analytics.live_order_metrics
analytics.customer_app_event_metrics
analytics.customer_funnel_metrics
analytics.rider_metrics
analytics.order_lifecycle_state
analytics.customer_app_session_state
analytics.rider_realtime_state
monitoring.realtime_alerts
```

This means the dashboard needs to understand too many backend table details.

## Improved Serving Layer Design

After Milestone 7, the flow becomes:

```text
Kafka events
    ↓
Kafka consumers
    ↓
PostgreSQL metric/state tables
    ↓
SQL views / serving layer
    ↓
Streamlit dashboard
```

The dashboard becomes a consumer of clean serving views.

## Views Created

### `analytics.vw_executive_summary`

Combines the most important KPIs:

```text
total_orders
total_revenue
delivered_orders
payment_failures
cart_abandons
unique_riders_seen
```

### `analytics.vw_order_operations`

Shows order-related operational metrics.

### `analytics.vw_customer_funnel_summary`

Shows customer app funnel event counts and conversion rates.

### `analytics.vw_rider_operations_summary`

Shows rider metrics such as rider assignments, delivered orders, and location updates.

### `analytics.vw_latest_order_states`

Shows latest known status of recent orders.

### `analytics.vw_latest_customer_sessions`

Shows recent customer app sessions.

### `analytics.vw_latest_rider_states`

Shows latest known rider locations/status.

### `analytics.vw_top_riders_by_deliveries`

Shows top riders by delivered orders.

### `analytics.vw_realtime_alerts`

Shows recent operational alerts.

## Why This Is Interview-Friendly

This milestone demonstrates an important data engineering concept:

```text
Do not expose raw backend processing tables directly to dashboards.
Create a clean serving layer.
```

This is similar to building data marts or semantic views in real analytics platforms.

## Files Created

```text
sql/create_dashboard_views.sql
docs/milestone_7_sql_views_serving_layer.md
docs/serving_layer_design.md
docs/milestone_7_runbook.md
```

## Completion Criteria

Milestone 7 is complete when:

```text
create_dashboard_views.sql exists
dashboard views are created in PostgreSQL
views return data correctly
dashboard can be updated to read from views
project has a cleaner serving layer
```
