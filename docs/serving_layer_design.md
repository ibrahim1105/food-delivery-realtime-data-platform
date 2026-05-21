# Serving Layer Design

## Purpose

The serving layer provides clean, dashboard-ready SQL views on top of backend analytics tables.

The goal is to separate processing tables from reporting tables.

## Why Not Query Raw Metric Tables Directly?

Direct table access works for small projects, but it becomes messy as the project grows.

Example raw/backend tables:

```text
analytics.live_order_metrics
analytics.customer_app_event_metrics
analytics.customer_funnel_metrics
analytics.rider_metrics
analytics.order_lifecycle_state
analytics.rider_realtime_state
monitoring.realtime_alerts
```

If the dashboard queries all of these directly, the dashboard becomes tightly coupled to backend implementation details.

If a table name or metric structure changes, the dashboard breaks.

## Serving Layer Pattern

A better pattern is:

```text
Backend tables
        ↓
SQL views
        ↓
Dashboard
```

The SQL views act as a contract between the data platform and the dashboard.

## Benefits

### Cleaner dashboard code

The dashboard can query simple views instead of many raw tables.

### Stable interface

If backend tables change, we can update the view while keeping the dashboard query the same.

### Business-friendly names

Views can expose clean KPI names and dashboard-ready columns.

### Easier testing

We can test views directly in PostgreSQL.

### Better interview story

This shows understanding of serving-layer design, semantic modelling, and dashboard-readiness.

## View Naming Convention

All dashboard-serving views use the prefix:

```text
vw_
```

Examples:

```text
analytics.vw_executive_summary
analytics.vw_order_operations
analytics.vw_customer_funnel_summary
analytics.vw_rider_operations_summary
```

## Raw Tables vs Views

### Raw / backend tables

Used by consumers:

```text
analytics.live_order_metrics
analytics.customer_app_event_metrics
analytics.rider_metrics
```

### Serving views

Used by dashboard:

```text
analytics.vw_executive_summary
analytics.vw_order_operations
analytics.vw_customer_funnel_summary
```

## Future Enhancement

Later, when dbt is introduced, these SQL views can become dbt models.

That would give us:

```text
version-controlled models
tests
documentation
lineage
deployment workflow
```

So Milestone 7 also prepares the project for dbt.
