# Milestone 6 Runbook

## Step 1: Make Sure Docker Services Are Running

```bash
docker compose up -d
```

Check:

```bash
docker ps
```

Expected containers:

```text
food_delivery_zookeeper
food_delivery_kafka
food_delivery_postgres
```

## Step 2: Make Sure PostgreSQL Tables Exist

Open PostgreSQL:

```bash
docker exec -it food_delivery_postgres psql -U postgres -d food_delivery
```

Check tables:

```sql
\dt analytics.*
\dt monitoring.*
```

Expected tables include:

```text
analytics.live_order_metrics
analytics.order_lifecycle_state
analytics.customer_app_event_metrics
analytics.customer_funnel_metrics
analytics.customer_app_session_state
monitoring.realtime_alerts
```

Exit:

```sql
\q
```

## Step 3: Install Required Python Packages

```bash
python -m pip install streamlit pandas sqlalchemy psycopg2-binary plotly python-dotenv
```

If your terminal uses `python3`:

```bash
python3 -m pip install streamlit pandas sqlalchemy psycopg2-binary plotly python-dotenv
```

## Step 4: Create Dashboard File

Create:

```text
src/dashboard/realtime_dashboard.py
```

## Step 5: Run the Dashboard

From the project root:

```bash
streamlit run src/dashboard/realtime_dashboard.py
```

The dashboard should open at:

```text
http://localhost:8501
```

## Step 6: Generate Fresh Data

Open another terminal and run the order lifecycle producer:

```bash
python -m src.producers.coordinated_order_lifecycle_producer
```

Run the customer app producer:

```bash
python -m src.producers.customer_app_event_producer
```

Make sure the consumers are also running in separate terminals:

```bash
python -m src.consumers.order_lifecycle_metrics_consumer
python -m src.consumers.customer_app_metrics_consumer
```

## Step 7: Refresh Dashboard

Click the refresh button in the Streamlit dashboard.

You should see updated metrics.

## Step 8: Commit Changes

```bash
git status
git add .
git commit -m "Add Streamlit dashboard for real-time metrics"
git push
```

## Troubleshooting

### Error: No module named streamlit

Run:

```bash
python -m pip install streamlit
```

### Error: No module named plotly

Run:

```bash
python -m pip install plotly
```

### PostgreSQL connection error

Check that PostgreSQL is running:

```bash
docker ps
```

Make sure the dashboard uses:

```text
localhost:5434
```

### Dashboard is empty

Make sure producers and consumers have run.

Check PostgreSQL manually:

```sql
SELECT * FROM analytics.live_order_metrics;
SELECT * FROM analytics.customer_app_event_metrics;
```

### Port 8501 already in use

Run Streamlit on another port:

```bash
streamlit run src/dashboard/realtime_dashboard.py --server.port 8502
```
