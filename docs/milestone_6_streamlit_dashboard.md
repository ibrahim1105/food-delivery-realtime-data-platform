# Milestone 6: Build Streamlit Dashboard for Real-Time Metrics

## Objective

The goal of Milestone 6 is to build a Streamlit dashboard that reads real-time metrics from PostgreSQL and displays them in a simple, business-friendly way.

By this point, our pipeline is:

```text
Kafka producers
        ↓
Kafka topics
        ↓
Kafka consumers
        ↓
PostgreSQL analytics tables
        ↓
Streamlit dashboard
```

In simple terms:

```text
Events happen → Consumers calculate metrics → Dashboard shows live results
```

## What the Dashboard Shows

The dashboard will show:

```text
Order lifecycle metrics
Payment metrics
Restaurant acceptance metrics
Delivery metrics
Customer app funnel metrics
Latest order states
Latest customer sessions
Realtime alerts
```

## Why Streamlit

Streamlit is useful because it allows us to quickly build an interactive Python dashboard without needing frontend development.

For this project, Streamlit helps demonstrate the business value of the data pipeline.

Instead of only showing terminal logs and SQL tables, we can show metrics visually.

## Dashboard Pages

The dashboard will contain these sections:

```text
1. Executive Overview
2. Order Lifecycle Metrics
3. Customer App Funnel
4. Latest Order State
5. Latest Customer Sessions
6. Realtime Alerts
```

## PostgreSQL Tables Used

The dashboard reads from these tables:

```text
analytics.live_order_metrics
analytics.order_lifecycle_state
monitoring.realtime_alerts
analytics.customer_app_event_metrics
analytics.customer_funnel_metrics
analytics.customer_app_session_state
```

## Files Created in This Milestone

```text
src/dashboard/realtime_dashboard.py
docs/milestone_6_streamlit_dashboard.md
docs/dashboard_design.md
docs/milestone_6_runbook.md
```

## Required Python Packages

Before running the dashboard, install:

```bash
python -m pip install streamlit pandas sqlalchemy psycopg2-binary plotly python-dotenv
```

If your terminal uses `python3`:

```bash
python3 -m pip install streamlit pandas sqlalchemy psycopg2-binary plotly python-dotenv
```

## How to Run

From the project root:

```bash
streamlit run src/dashboard/realtime_dashboard.py
```

The dashboard should open in the browser.

Usually the URL is:

```text
http://localhost:8501
```

## Completion Criteria

Milestone 6 is complete when:

```text
Streamlit dashboard runs successfully
Dashboard connects to PostgreSQL
Order lifecycle metrics are visible
Customer funnel metrics are visible
Latest order states are visible
Latest customer sessions are visible
Realtime alerts are visible
Dashboard can be refreshed after new events are produced
```
