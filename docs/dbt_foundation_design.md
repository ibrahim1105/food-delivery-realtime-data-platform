# dbt Foundation Design

## Purpose

This document explains why dbt is introduced after loading Gold outputs to PostgreSQL.

## What dbt Does

dbt is used for SQL-based transformations, tests, documentation, and lineage.

In this project, dbt will sit on top of PostgreSQL.

The source data for dbt is:

```text
gold schema in PostgreSQL
```

Example source tables:

```text
gold.order_summary
gold.payment_summary
gold.customer_funnel_summary
gold.rider_performance_summary
```

dbt will create clean mart models from those sources.

## Why dbt Comes After Gold Loading

PySpark creates Gold Parquet files in the lakehouse.

PostgreSQL stores the Gold outputs in database tables.

dbt then manages SQL models on top of those database tables.

This separation is clean:

```text
PySpark → large-scale processing
PostgreSQL → serving database
dbt → SQL modelling, testing, documentation
```

## dbt Project Structure

```text
dbt_food_delivery/
├── dbt_project.yml
├── profiles.yml.example
└── models/
    ├── sources.yml
    └── gold/
        ├── mart_order_summary.sql
        ├── mart_payment_summary.sql
        ├── mart_customer_funnel_summary.sql
        ├── mart_rider_performance_summary.sql
        └── schema.yml
```

## Why We Use `profiles.yml.example`

The real dbt profile may contain credentials.

So we do not commit the actual local profile.

Instead, we commit:

```text
profiles.yml.example
```

The real file goes here:

```text
~/.dbt/profiles.yml
```

## dbt Models

### `mart_order_summary`

Reads from:

```text
gold.order_summary
```

Creates a clean order KPI model.

### `mart_payment_summary`

Reads from:

```text
gold.payment_summary
```

Creates a clean payment reporting model.

### `mart_customer_funnel_summary`

Reads from:

```text
gold.customer_funnel_summary
```

Creates customer funnel reporting metrics.

### `mart_rider_performance_summary`

Reads from:

```text
gold.rider_performance_summary
```

Creates rider performance reporting metrics.

## dbt Tests

In `schema.yml`, we can add simple tests such as:

```text
not_null
unique
accepted_values
```

This makes the project more professional because it proves we are not only transforming data but also testing it.

## Future Enhancements

Later we can add:

```text
dbt docs generate
dbt docs serve
more marts
source freshness checks
relationships tests
accepted value tests
macros
exposures for dashboard
Airflow dbt orchestration
```
