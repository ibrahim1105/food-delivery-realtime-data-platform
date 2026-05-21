# Milestone 7 Runbook

## Step 1: Make Sure PostgreSQL Is Running

```bash
docker compose up -d
```

Check:

```bash
docker ps
```

Expected container:

```text
food_delivery_postgres
```

## Step 2: Make Sure Source Tables Exist

Open PostgreSQL:

```bash
docker exec -it food_delivery_postgres psql -U postgres -d food_delivery
```

Run:

```sql
\dt analytics.*
\dt monitoring.*
```

Expected source tables include:

```text
analytics.live_order_metrics
analytics.order_lifecycle_state
analytics.customer_app_event_metrics
analytics.customer_funnel_metrics
analytics.customer_app_session_state
analytics.rider_metrics
analytics.rider_realtime_state
analytics.rider_delivery_summary
monitoring.realtime_alerts
```

Exit:

```sql
\q
```

## Step 3: Create SQL Views File

Create:

```text
sql/create_dashboard_views.sql
```

Paste the SQL provided in Milestone 7.

## Step 4: Run SQL Views Script

```bash
docker exec -i food_delivery_postgres psql \
  -U postgres \
  -d food_delivery < sql/create_dashboard_views.sql
```

## Step 5: Verify Views

Open PostgreSQL:

```bash
docker exec -it food_delivery_postgres psql -U postgres -d food_delivery
```

List views:

```sql
\dv analytics.*
```

Test executive summary view:

```sql
SELECT *
FROM analytics.vw_executive_summary;
```

Test order operations view:

```sql
SELECT *
FROM analytics.vw_order_operations;
```

Test customer funnel view:

```sql
SELECT *
FROM analytics.vw_customer_funnel_summary;
```

Test rider operations view:

```sql
SELECT *
FROM analytics.vw_rider_operations_summary;
```

Exit:

```sql
\q
```

## Step 6: Update Dashboard

Update `src/dashboard/realtime_dashboard.py` to read from views where possible.

Recommended view-based queries:

```sql
SELECT * FROM analytics.vw_executive_summary;
SELECT * FROM analytics.vw_order_operations;
SELECT * FROM analytics.vw_customer_funnel_summary;
SELECT * FROM analytics.vw_rider_operations_summary;
SELECT * FROM analytics.vw_latest_order_states;
SELECT * FROM analytics.vw_latest_customer_sessions;
SELECT * FROM analytics.vw_latest_rider_states;
SELECT * FROM analytics.vw_top_riders_by_deliveries;
SELECT * FROM analytics.vw_realtime_alerts;
```

## Step 7: Run Dashboard

```bash
streamlit run src/dashboard/realtime_dashboard.py
```

## Step 8: Commit Changes

```bash
git status
git add .
git commit -m "Add PostgreSQL serving layer views"
git push
```

## Troubleshooting

### Error: relation does not exist

This means one of the source tables is missing.

Run the previous table creation scripts first:

```bash
docker exec -i food_delivery_postgres psql \
  -U postgres \
  -d food_delivery < sql/create_realtime_metrics_tables.sql

docker exec -i food_delivery_postgres psql \
  -U postgres \
  -d food_delivery < sql/create_customer_app_metrics_tables.sql

docker exec -i food_delivery_postgres psql \
  -U postgres \
  -d food_delivery < sql/create_rider_metrics_tables.sql
```

### Views show zero values

That means consumers have not processed events yet.

Run producers and consumers again, then query views.
