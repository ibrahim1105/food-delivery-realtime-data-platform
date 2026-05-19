# Food Delivery Real-Time Data Platform

## Project Overview

This project is an advanced data engineering platform for a fictional food delivery company.

It simulates real-time food delivery events such as orders, payments, rider locations, restaurant updates, and customer app activity. These events will later be streamed through Kafka, processed using Python consumers and PySpark, stored in a lakehouse-style structure, transformed with dbt, orchestrated with Airflow, and visualised through a Streamlit dashboard.

## Current Status

Milestone 1 completed:

- Business requirements defined
- Architecture planned
- Folder structure created
- Initial documentation added

Milestone 2 completed:

- Synthetic reference data generation added
- Customer, restaurant, menu item, and rider datasets created
- Reference data designed for realistic Kafka event generation
- Data dictionary documented

## Target Architecture

```text
Python Event Producers
    ↓
Apache Kafka Topics
    ↓
Kafka Consumers / Spark Streaming
    ↓
Bronze, Silver, Gold Data Lake
    ↓
PostgreSQL Serving Layer
    ↓
dbt Models and Tests
    ↓
Airflow Orchestration
    ↓
Streamlit Dashboard
    ↓
Mock Alerts and Monitoring
```

## Milestone 2: Reference Data

The project now includes reference/master data for:

- Customers
- Restaurants
- Menu items
- Riders

These datasets are generated using:

```text
src/utils/generate_reference_data.py
```

Generated output files:

```text
data/reference/customers.csv
data/reference/restaurants.csv
data/reference/menu_items.csv
data/reference/riders.csv
```

## Why Reference Data Matters

Reference data is the foundation for realistic event generation.

For example, when we later generate an order event, the event should contain a real `customer_id`, a real `restaurant_id`, and valid menu items from that restaurant.

Without reference data, Kafka events would contain random IDs with no business meaning.

## How to Generate Reference Data

From the project root, run:

```bash
python src/utils/generate_reference_data.py
```

After running the script, check:

```bash
ls data/reference
```

Expected files:

```text
customers.csv
restaurants.csv
menu_items.csv
riders.csv
```

## Main Tools

- Python
- pandas
- numpy
- Faker
- CSV files
- Git/GitHub

## Next Milestone

Milestone 3 will focus on Dockerising Kafka and PostgreSQL.

We will create a Docker Compose setup for:

- Kafka
- PostgreSQL
- Kafka topic creation
- Basic service validation
