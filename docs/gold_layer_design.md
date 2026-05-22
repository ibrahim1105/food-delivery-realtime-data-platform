# Gold Layer Design

## Purpose

The Gold layer stores business-ready analytics datasets.

It is built from the Silver valid records.

Gold data is easier for analysts, dashboards, and reporting systems to consume.

## Bronze vs Silver vs Gold

### Bronze

Raw Kafka event storage.

### Silver

Cleaned and validated event records.

### Gold

Aggregated business-level datasets.

## Gold Dataset Examples

### Order Summary

Shows order-level metrics such as:

```text
total orders
total revenue
average order value
```

### Payment Summary

Shows payment status counts and amounts.

Example:

```text
success payments
failed payments
total payment amount by status
```

### Customer Funnel Summary

Shows customer app behaviour counts.

Example:

```text
app open
restaurant view
add to cart
checkout started
order placed
cart abandon
```

### Rider Performance Summary

Shows delivery activity by rider.

Example:

```text
assigned count
picked up count
delivered count
delivery failed count
```

### Restaurant Performance Summary

Shows order and restaurant acceptance metrics.

Example:

```text
orders by restaurant
restaurant accepted count
restaurant rejected count
```

## Why Gold Uses Aggregations

Event-level data is useful, but business teams usually ask aggregated questions.

Example:

Instead of asking:

```text
Show every payment event.
```

They ask:

```text
How many payments failed?
What is the failure rate?
```

Gold tables answer these questions directly.

## Relationship with PostgreSQL and Dashboard

At this stage, Gold is stored as Parquet files.

Later, we can either:

```text
load Gold outputs into PostgreSQL
or
use dbt on PostgreSQL models
or
query Gold files directly using Spark/DuckDB
```

For this project roadmap, Gold prepares the foundation for dbt and orchestration.

## Simple Design Principle

Milestone 11 should stay focused:

```text
Read Silver valid data
Create business aggregations
Write Gold Parquet datasets
```

No Kafka connection.

No streaming complexity.

No dashboard change yet.
