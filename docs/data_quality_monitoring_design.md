# Data Quality and Monitoring Design

## Purpose

This document explains the data quality and monitoring design for the food delivery data platform.

The goal is to move from simply running pipelines to actively checking whether the pipeline output is reliable.

## Why Data Quality Is Important

A pipeline can fail in two ways.

### Technical Failure

The job crashes.

Example:

```text
Spark job fails
PostgreSQL connection fails
dbt model fails
Airflow task fails
```

These are easy to detect.

### Silent Data Failure

The job succeeds, but the data is wrong.

Example:

```text
Gold table is empty
Revenue is null
Payment records are missing
Rejected records increased
Customer funnel output is empty
```

Silent data failures are dangerous because they can go unnoticed.

Milestone 14 focuses on detecting these silent failures.

## Monitoring Layers

The monitoring design has three layers.

### Layer 1: Check Results

Every check writes a record to:

```text
monitoring.data_quality_check_results
```

This table stores:

```text
check name
check category
target table
status
actual value
expected condition
message
checked timestamp
```

### Layer 2: Pipeline Health Summary

A summary is written to:

```text
monitoring.pipeline_health_summary
```

This gives a high-level view of:

```text
total checks
passed checks
failed checks
warning checks
pipeline status
```

### Layer 3: Alerts

Failed or warning checks create records in:

```text
monitoring.pipeline_alerts
```

This allows the dashboard or Airflow logs to show operational issues.

## Check Statuses

The check statuses are:

```text
PASS
WARN
FAIL
```

### PASS

The check is healthy.

### WARN

The issue is not critical, but should be reviewed.

### FAIL

The issue is serious and should be investigated.

## Why Store Results in PostgreSQL?

PostgreSQL is already part of the project and acts as the serving database.

Storing monitoring results in PostgreSQL makes it easy to:

```text
query check history
build dashboard panels
connect to BI tools
track pipeline health over time
```

## Airflow Role

Airflow runs the data quality scripts as part of orchestration.

Airflow shows task-level success or failure.

PostgreSQL monitoring tables show data-level quality results.

Together, they provide a stronger operational view.

## Future Enhancements

Later, this can be expanded with:

```text
Great Expectations
Soda Core
dbt tests integration
Slack alerts
email alerts
freshness checks
anomaly detection
data contracts
dashboard monitoring page
```
