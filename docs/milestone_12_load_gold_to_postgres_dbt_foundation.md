# Milestone 12: Load Gold Outputs to PostgreSQL / dbt Foundation

## Objective

The goal of Milestone 12 is to connect the lakehouse Gold layer to PostgreSQL and prepare the project for dbt.

The flow becomes:

```text
data_lake/gold/
        ↓
Python load script
        ↓
PostgreSQL gold schema
        ↓
dbt foundation
        ↓
future dbt models, tests, and documentation
```

## Why This Milestone Matters

So far, the lakehouse flow is:

```text
Bronze → Silver → Gold
```

Gold datasets are stored as Parquet files.

That is good for Spark-based analytics, but PostgreSQL is still our serving database.

So in this milestone, we load Gold Parquet outputs into PostgreSQL tables.

Then we set up the basic dbt project structure so future transformations and tests can be managed professionally.

## What We Are Building

This milestone creates:

```text
sql/create_gold_schema.sql
src/loaders/load_gold_to_postgres.py
dbt_food_delivery/dbt_project.yml
dbt_food_delivery/profiles.yml.example
dbt_food_delivery/models/sources.yml
dbt_food_delivery/models/gold/mart_order_summary.sql
dbt_food_delivery/models/gold/mart_payment_summary.sql
dbt_food_delivery/models/gold/mart_customer_funnel_summary.sql
dbt_food_delivery/models/gold/mart_rider_performance_summary.sql
dbt_food_delivery/models/gold/schema.yml
```

## PostgreSQL Gold Tables

The loader script will create/load these PostgreSQL tables:

```text
gold.order_summary
gold.payment_summary
gold.customer_funnel_summary
gold.rider_performance_summary
gold.restaurant_order_summary
gold.restaurant_decision_summary
```

## dbt Foundation

dbt will not replace PySpark in this project.

PySpark is used for large-scale Bronze, Silver, and Gold lakehouse processing.

dbt will sit on top of PostgreSQL and help with:

```text
SQL modelling
testing
documentation
lineage
serving-layer transformations
analytics marts
```

## Simple Explanation

PySpark creates the Gold Parquet datasets.

PostgreSQL stores the Gold data in database tables.

dbt creates clean SQL models and tests on top of those PostgreSQL tables.

## Completion Criteria

Milestone 12 is complete when:

```text
Gold Parquet files exist
PostgreSQL gold schema is created
Gold Parquet data loads into PostgreSQL
dbt project folder exists
dbt can connect to PostgreSQL
dbt debug passes
dbt run creates mart models
dbt test passes
```
