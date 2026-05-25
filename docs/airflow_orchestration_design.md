# Airflow Orchestration Design

## Purpose

This document explains how Airflow fits into the food delivery data engineering project.

Airflow is used to orchestrate the batch pipeline.

## Current Pipeline Components

We currently have:

```text
Kafka producers
Kafka consumers
Spark Bronze ingestion
Spark Silver cleaning
Spark Gold aggregations
Gold to PostgreSQL loader
dbt models and tests
Streamlit dashboard
```

Not all of these should be controlled the same way.

## Services vs Batch Jobs

### Long-running services

These are usually started separately and kept running:

```text
Kafka
PostgreSQL
Spark Structured Streaming
Kafka consumers
Streamlit dashboard
```

They are service-style processes.

### Batch jobs

These run, finish, and produce outputs:

```text
Silver cleaning
Gold aggregations
Gold to PostgreSQL load
dbt run
dbt test
```

These are ideal for Airflow.

## DAG Design

The Airflow DAG will be:

```text
food_delivery_batch_pipeline
```

It will contain these tasks:

```text
start
run_silver_cleaning_validation
run_gold_aggregations
load_gold_to_postgres
run_dbt_models
run_dbt_tests
end
```

## Why This Order?

### 1. Silver before Gold

Gold depends on clean Silver data.

### 2. Gold before PostgreSQL load

PostgreSQL load depends on Gold Parquet outputs.

### 3. PostgreSQL load before dbt

dbt reads from PostgreSQL gold tables.

### 4. dbt run before dbt test

Tests should run after dbt models are built.

## Airflow Operator Used

For simplicity, we use:

```text
BashOperator
```

Each task runs a terminal command.

Example:

```bash
python -m src.spark.silver_cleaning_validation
```

This keeps the DAG easy to understand.

## Why Not PythonOperator?

PythonOperator is useful when functions are importable and lightweight.

But here, our tasks are command-style pipeline jobs.

BashOperator is simpler for:

```text
PySpark script execution
Python loader execution
dbt run
dbt test
```

## Scheduling

For learning, we start with manual trigger only:

```text
schedule_interval=None
```

Later, we can schedule it daily or hourly.

Manual trigger is safer while testing.

## Future Enhancements

Later, we can add:

```text
task retries
email or Slack alerts
data quality checks
Airflow variables
Airflow connections
DockerOperator
separate DAGs for ingestion and transformations
production-style service deployment
```
