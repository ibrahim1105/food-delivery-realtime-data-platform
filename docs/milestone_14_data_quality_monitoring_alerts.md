# Milestone 14: Data Quality, Monitoring, and Alerts

## Objective

The goal of Milestone 14 is to add a proper data quality and monitoring layer to the food delivery data platform.

Until now, the project has focused on ingestion, transformation, modelling, dashboarding, and orchestration.

In this milestone, we add checks that answer:

```text
Did the pipeline produce data?
Are the key tables empty?
Are required business fields missing?
Are there rejected records?
Are important metrics suspicious?
Should an alert be raised?
```

## Why This Milestone Matters

A data pipeline is not complete just because it runs successfully.

In real data engineering, a pipeline can technically succeed but still produce bad or incomplete data.

Examples:

```text
Silver job runs but writes zero valid orders
Gold job runs but total revenue is null
Payment failure rate becomes unusually high
Rejected records increase
Rider delivery data is missing
dbt models run but marts are empty
```

Monitoring and data quality checks help detect these issues early.

## What We Are Building

This milestone creates:

```text
sql/create_monitoring_quality_tables.sql
src/validation/data_quality_checks.py
src/validation/pipeline_monitoring_checks.py
dags/food_delivery_data_quality_dag.py
```

## Monitoring Tables

We will create these PostgreSQL tables:

```text
monitoring.data_quality_check_results
monitoring.pipeline_health_summary
monitoring.pipeline_alerts
```

## Types of Checks

### Data Availability Checks

These checks confirm that expected datasets are not empty.

Examples:

```text
gold.order_summary has rows
gold.payment_summary has rows
gold.customer_funnel_summary has rows
gold.rider_performance_summary has rows
```

### Business Metric Checks

These checks validate key metrics.

Examples:

```text
total_orders should be greater than 0
total_revenue should not be negative
payment_count should not be negative
delivered_count should not be negative
```

### Rejected Records Monitoring

These checks detect whether Silver rejected records exist.

Rejected records are not always bad, but they should be visible.

### Alert Generation

If a check fails, an alert is inserted into:

```text
monitoring.pipeline_alerts
```

## Airflow Integration

We will add a separate Airflow DAG:

```text
food_delivery_data_quality_pipeline
```

The task flow is:

```text
start
  ↓
run_data_quality_checks
  ↓
run_pipeline_monitoring_checks
  ↓
end
```

## Completion Criteria

Milestone 14 is complete when:

```text
monitoring tables are created
data quality check script runs successfully
pipeline monitoring script runs successfully
check results are inserted into PostgreSQL
alerts are created for failed checks
Airflow data quality DAG appears in Airflow UI
Airflow data quality DAG runs successfully
```
