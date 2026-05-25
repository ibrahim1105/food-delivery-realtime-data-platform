# Milestone 13: Airflow Orchestration

## Objective

The goal of Milestone 13 is to orchestrate the batch part of the data engineering pipeline using Apache Airflow.

So far, we have built separate scripts:

```text
Silver cleaning and validation
Gold aggregations
Gold to PostgreSQL load
dbt run
dbt test
```

Now we will connect these steps into one scheduled Airflow DAG.

## Why Airflow?

Airflow is an orchestration tool.

It does not replace PySpark, PostgreSQL, or dbt.

Instead, Airflow controls when each step should run and in what order.

In simple terms:

```text
Airflow = pipeline manager
```

It answers:

```text
Which task runs first?
Which task runs after that?
What happens if a task fails?
When should the pipeline run?
Can I rerun a failed task?
Can I see logs?
```

## What We Are Orchestrating

For this milestone, we orchestrate the batch/lakehouse and dbt flow:

```text
1. Silver cleaning and validation
2. Gold aggregations
3. Load Gold outputs to PostgreSQL
4. dbt run
5. dbt test
```

The DAG flow is:

```text
start
  ↓
run_silver_cleaning_validation
  ↓
run_gold_aggregations
  ↓
load_gold_to_postgres
  ↓
run_dbt_models
  ↓
run_dbt_tests
  ↓
end
```

## What We Are Not Orchestrating Yet

We will not orchestrate the continuously running streaming jobs in this milestone.

These are long-running services:

```text
Kafka
Spark Structured Streaming
Python Kafka consumers
Streamlit dashboard
```

Those are better treated as services, not short batch tasks.

Airflow is better used here for repeatable batch jobs.

## Files Created

```text
dags/food_delivery_batch_pipeline_dag.py
docs/milestone_13_airflow_orchestration.md
docs/airflow_orchestration_design.md
docs/milestone_13_runbook.md
```

## Completion Criteria

Milestone 13 is complete when:

```text
Airflow webserver starts successfully
Airflow scheduler starts successfully
DAG appears in Airflow UI
DAG tasks are visible
DAG can be triggered manually
Silver task runs
Gold task runs
Gold-to-PostgreSQL task runs
dbt run task runs
dbt test task runs
```
