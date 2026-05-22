# Milestone 10: Silver Cleaning and Validation with PySpark

## Objective

The goal of Milestone 10 is to create the Silver layer of the lakehouse.

The Silver layer reads raw Bronze Spark data and produces cleaned, structured, validated datasets.

The flow is:

```text
data_lake/bronze_spark/
        ↓
PySpark cleaning and validation job
        ↓
data_lake/silver/
```

## What Bronze Contains

Bronze data contains raw Kafka records.

Example Bronze columns:

```text
topic
partition
offset
kafka_timestamp
key
raw_value
ingestion_timestamp
ingestion_date
ingestion_hour
```

The important field is:

```text
raw_value
```

This contains the original JSON event string.

## What Silver Does

Silver will:

```text
parse raw JSON
extract business columns
cast data types
standardise timestamps
validate required fields
separate valid and rejected records
write clean Parquet files
```

## Why Silver Is Needed

Bronze is raw and good for storage.

But raw data is not ideal for analytics.

Silver gives us clean data that can be trusted for Gold aggregations later.

## Output Structure

Silver output will be written like this:

```text
data_lake/silver/
├── order_events/
│   ├── valid/
│   └── rejected/
├── payment_events/
│   ├── valid/
│   └── rejected/
├── restaurant_events/
│   ├── valid/
│   └── rejected/
├── delivery_status_events/
│   ├── valid/
│   └── rejected/
├── rider_location_events/
│   ├── valid/
│   └── rejected/
└── customer_app_events/
    ├── valid/
    └── rejected/
```

## Topics Processed

The Silver job processes:

```text
order_events
payment_events
restaurant_events
delivery_status_events
rider_location_events
customer_app_events
```

## Validation Examples

### Order events

Valid order events must have:

```text
event_id
order_id
customer_id
restaurant_id
order_total > 0
event_timestamp
```

### Payment events

Valid payment events must have:

```text
event_id
payment_id
order_id
payment_status
amount >= 0
event_timestamp
```

### Delivery status events

Valid delivery status events must have:

```text
event_id
order_id
rider_id
delivery_status
event_timestamp
```

### Customer app events

Valid customer app events must have:

```text
event_id
session_id
customer_id
event_type
event_timestamp
```

## Why We Keep Rejected Records

Rejected records are useful.

We do not simply delete bad records.

We store rejected records because they help with:

```text
debugging
data quality monitoring
source system investigation
audit trail
future fixes
```

## Files Created

```text
src/spark/silver_cleaning_validation.py
docs/milestone_10_silver_cleaning_validation_pyspark.md
docs/silver_layer_design.md
docs/milestone_10_runbook.md
```

## Required Packages

```bash
python -m pip install pyspark pyarrow
```

## Completion Criteria

Milestone 10 is complete when:

```text
silver_cleaning_validation.py runs successfully
Bronze Spark files are read
JSON raw_value is parsed
valid records are written to data_lake/silver/*/valid
rejected records are written to data_lake/silver/*/rejected
valid and rejected counts are printed
```
