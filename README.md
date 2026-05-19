# Food Delivery Real-Time Data Platform

## Project Overview

This project is an advanced data engineering platform for a food delivery company.

It simulates real-time events such as orders, payments, rider locations, restaurant updates, and customer app activity. These events are streamed through Kafka, processed using Python consumers and PySpark, stored in a lakehouse-style structure, transformed with dbt, orchestrated with Airflow, and visualised through a Streamlit dashboard.

## Business Goals

The platform is designed to answer questions such as:

- How many orders are happening in real time?
- Which restaurants are trending?
- Are payments failing?
- Are riders delayed?
- Which areas are busiest?
- Are customers abandoning carts?
- Are there operational alerts?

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