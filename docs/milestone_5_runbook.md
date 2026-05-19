# Milestone 5 Runbook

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

---

## Step 2: Make Sure Kafka Topics Exist

```bash
./docker/scripts/create_kafka_topics.sh
```

Check topics:

```bash
docker exec food_delivery_kafka kafka-topics --bootstrap-server localhost:9092 --list
```

Expected topics:

```text
order_events
payment_events
restaurant_events
delivery_status_events
rider_location_events
customer_app_events
```

---

## Step 3: Install Required Packages

```bash
python -m pip install confluent-kafka sqlalchemy psycopg2-binary python-dotenv
```

If your terminal uses `python3`:

```bash
python3 -m pip install confluent-kafka sqlalchemy psycopg2-binary python-dotenv
```

---

## Step 4: Create PostgreSQL Metric Tables

Create this SQL file:

```text
sql/create_realtime_metrics_tables.sql
```

Then run:

```bash
docker exec -i food_delivery_postgres psql \
  -U postgres \
  -d food_delivery < sql/create_realtime_metrics_tables.sql
```

---

## Step 5: Run the Consumer

Open terminal 1 and run:

```bash
python -m src.consumers.order_lifecycle_metrics_consumer
```

The consumer will keep running and waiting for Kafka events.

---

## Step 6: Run the Coordinated Producer

Open terminal 2 and run:

```bash
python -m src.producers.coordinated_order_lifecycle_producer
```

This sends realistic lifecycle events into Kafka.

---

## Step 7: Check PostgreSQL Metrics

Open PostgreSQL:

```bash
docker exec -it food_delivery_postgres psql -U postgres -d food_delivery
```

Check live metrics:

```sql
SELECT *
FROM analytics.live_order_metrics
ORDER BY metric_name;
```

Check order state:

```sql
SELECT *
FROM analytics.order_lifecycle_state
ORDER BY updated_at DESC
LIMIT 10;
```

Check alerts:

```sql
SELECT *
FROM monitoring.realtime_alerts
ORDER BY created_at DESC
LIMIT 10;
```

Exit PostgreSQL:

```sql
\q
```

---

## Step 8: Stop the Consumer

In the consumer terminal, press:

```text
CTRL + C
```

---

## Step 9: Commit Changes

```bash
git status
git add .
git commit -m "Add Kafka consumer for real-time order lifecycle metrics"
git push
```

---

## Troubleshooting

### Error: No module named confluent_kafka

Install:

```bash
python -m pip install confluent-kafka
```

### Error: No module named sqlalchemy

Install:

```bash
python -m pip install sqlalchemy psycopg2-binary
```

### Error: No module named src

Run the script using module mode from the project root:

```bash
python -m src.consumers.order_lifecycle_metrics_consumer
```

Do not run:

```bash
python src/consumers/order_lifecycle_metrics_consumer.py
```

### Consumer is running but no metrics update

Make sure the producer is running in another terminal:

```bash
python -m src.producers.coordinated_order_lifecycle_producer
```

### PostgreSQL connection error

Make sure PostgreSQL is running:

```bash
docker ps
```

And check that the local port is:

```text
localhost:5434
```
