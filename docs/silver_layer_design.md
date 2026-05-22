# Silver Layer Design

## Purpose

The Silver layer converts raw Bronze data into clean, typed, validated data.

Bronze is raw.

Silver is clean.

Gold will be business-ready.

## Bronze vs Silver

### Bronze

Bronze stores raw Kafka messages.

It is useful for:

```text
raw history
audit
reprocessing
debugging
```

### Silver

Silver stores parsed and validated business records.

It is useful for:

```text
analytics
Gold aggregations
data quality checks
trusted downstream processing
```

## Validation Strategy

The Silver job uses simple validation rules.

Each record is marked as either:

```text
valid
rejected
```

Rejected records include:

```text
rejection_reason
```

This helps us understand why a record failed validation.

## Why Separate Valid and Rejected Data?

This is a common data engineering pattern.

Instead of failing the whole pipeline because of a few bad records, we separate them.

```text
Good records → Silver valid
Bad records  → Silver rejected
```

This keeps the pipeline reliable.

## Topic-Level Processing

Each Kafka topic has different fields.

So the Silver job processes each topic separately.

Example:

```text
order_events have order_total
payment_events have payment_status
rider_location_events have latitude and longitude
customer_app_events have session_id and event_type
```

This keeps the logic easy to understand.

## Output Format

Silver data is written as:

```text
Parquet
```

Parquet is efficient for Spark and analytics.

## Future Gold Layer

The Gold layer will read Silver valid records and create business-level datasets such as:

```text
gold_order_lifecycle
gold_payment_summary
gold_customer_funnel
gold_rider_performance
gold_restaurant_performance
```

## Simple Design Principle

Milestone 10 should stay simple:

```text
Read Bronze
Parse JSON
Validate
Write Silver valid/rejected
```

No dashboard logic.

No PostgreSQL loading.

No dbt yet.

Those come later.
