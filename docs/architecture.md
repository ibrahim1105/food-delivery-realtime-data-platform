# Architecture

## High-Level Architecture

```text
Python Event Producers
        ↓
Apache Kafka
        ↓
Kafka Consumers and Spark Structured Streaming
        ↓
Bronze Data Lake
        ↓
Silver Data Lake
        ↓
Gold Data Lake
        ↓
PostgreSQL Serving Layer
        ↓
dbt Models and Tests
        ↓
Streamlit Dashboard
        ↓
Mock Alerts