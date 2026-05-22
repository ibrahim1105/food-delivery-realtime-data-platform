# Milestone 11: Gold Aggregations with PySpark

## Objective

The goal of Milestone 11 is to build the Gold layer of the lakehouse.

The Gold layer reads clean Silver data and creates business-ready aggregated datasets.

The flow is:

```text
data_lake/silver/
        ↓
PySpark Gold aggregation job
        ↓
data_lake/gold/
```

## What Gold Means

In lakehouse architecture:

```text
Bronze = raw data
Silver = cleaned and validated data
Gold = business-ready aggregated data
```

Gold is the layer closest to reporting, dashboards, business analytics, and downstream users.

## Why Gold Is Needed

Silver contains clean event-level records.

Gold converts those event-level records into business summaries.

For example:

```text
Silver order_events      → Gold order summary
Silver payment_events    → Gold payment summary
Silver customer events   → Gold customer funnel
Silver rider events      → Gold rider performance
```

## Gold Outputs Created

This milestone creates these Gold datasets:

```text
data_lake/gold/order_summary/
data_lake/gold/payment_summary/
data_lake/gold/customer_funnel_summary/
data_lake/gold/rider_performance_summary/
data_lake/gold/restaurant_performance_summary/
```

## Business Questions Answered

Gold datasets answer questions such as:

```text
How many orders were created?
What is total revenue?
How many payments succeeded or failed?
How many customers added items to cart?
How many orders were delivered?
Which riders completed the most deliveries?
Which restaurants received the most orders?
```

## Files Created

```text
src/spark/gold_aggregations.py
docs/milestone_11_gold_aggregations_pyspark.md
docs/gold_layer_design.md
docs/milestone_11_runbook.md
```

## Required Packages

```bash
python -m pip install pyspark pyarrow
```

## Completion Criteria

Milestone 11 is complete when:

```text
gold_aggregations.py runs successfully
Silver valid records are read
Gold Parquet datasets are created
Gold output files exist under data_lake/gold
Gold datasets can be inspected using pandas
```
