# Milestone 6B Runbook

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

## Step 2: Make Sure Kafka Topics Exist

```bash
./docker/scripts/create_kafka_topics.sh
```

Check:

```bash
docker exec food_delivery_kafka kafka-topics --bootstrap-server localhost:9092 --list
```

Expected rider-related topics:

```text
rider_location_events
delivery_status_events
```

## Step 3: Install Required Packages

```bash
python -m pip install confluent-kafka sqlalchemy psycopg2-binary python-dotenv pandas streamlit plotly
```

If your terminal uses `python3`:

```bash
python3 -m pip install confluent-kafka sqlalchemy psycopg2-binary python-dotenv pandas streamlit plotly
```

## Step 4: Create Rider Metrics SQL File

Create:

```text
sql/create_rider_metrics_tables.sql
```

Then run:

```bash
docker exec -i food_delivery_postgres psql \
  -U postgres \
  -d food_delivery < sql/create_rider_metrics_tables.sql
```

## Step 5: Create Rider Consumer File

Create:

```text
src/consumers/rider_metrics_consumer.py
```

## Step 6: Run Rider Consumer

Open Terminal 1:

```bash
python -m src.consumers.rider_metrics_consumer
```

## Step 7: Run Coordinated Lifecycle Producer

Open Terminal 2:

```bash
python -m src.producers.coordinated_order_lifecycle_producer
```

The producer sends both:

```text
delivery_status_events
rider_location_events
```

## Step 8: Check Rider Tables in PostgreSQL

Open PostgreSQL:

```bash
docker exec -it food_delivery_postgres psql -U postgres -d food_delivery
```

Check global metrics:

```sql
SELECT *
FROM analytics.rider_metrics
ORDER BY metric_name;
```

Check latest rider state:

```sql
SELECT *
FROM analytics.rider_realtime_state
ORDER BY updated_at DESC
LIMIT 10;
```

Check rider delivery summary:

```sql
SELECT *
FROM analytics.rider_delivery_summary
ORDER BY delivered_count DESC
LIMIT 10;
```

Exit:

```sql
\q
```

## Step 9: Update Dashboard

Update:

```text
src/dashboard/realtime_dashboard.py
```

Add rider data loading functions and a new Rider Operations tab.

## Step 10: Run Dashboard

```bash
streamlit run src/dashboard/realtime_dashboard.py
```

## Step 11: Commit Changes

```bash
git status
git add .
git commit -m "Add rider metrics consumer and dashboard section"
git push
```

## Troubleshooting

### Error: No module named confluent_kafka

```bash
python -m pip install confluent-kafka
```

### Error: relation analytics.rider_metrics does not exist

Run:

```bash
docker exec -i food_delivery_postgres psql \
  -U postgres \
  -d food_delivery < sql/create_rider_metrics_tables.sql
```

### Consumer is running but metrics do not update

Make sure the coordinated lifecycle producer is running:

```bash
python -m src.producers.coordinated_order_lifecycle_producer
```

### Dashboard does not show rider metrics

Check that the rider tables contain data first:

```sql
SELECT * FROM analytics.rider_metrics;
```
