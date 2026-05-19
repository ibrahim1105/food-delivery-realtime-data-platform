# Customer App Metrics Consumer Runbook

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

Expected topic:

```text
customer_app_events
```

## Step 3: Install Required Python Packages

```bash
python -m pip install confluent-kafka sqlalchemy psycopg2-binary python-dotenv pandas numpy faker
```

If your terminal uses `python3`:

```bash
python3 -m pip install confluent-kafka sqlalchemy psycopg2-binary python-dotenv pandas numpy faker
```

## Step 4: Create PostgreSQL Tables

Create this file:

```text
sql/create_customer_app_metrics_tables.sql
```

Then run:

```bash
docker exec -i food_delivery_postgres psql \
  -U postgres \
  -d food_delivery < sql/create_customer_app_metrics_tables.sql
```

## Step 5: Create Consumer File

Create:

```text
src/consumers/customer_app_metrics_consumer.py
```

## Step 6: Run Customer App Consumer

Open Terminal 1:

```bash
python -m src.consumers.customer_app_metrics_consumer
```

The consumer will wait for customer app events.

## Step 7: Run Customer App Producer

Open Terminal 2:

```bash
python -m src.producers.customer_app_event_producer
```

## Step 8: Check Metrics in PostgreSQL

Open PostgreSQL:

```bash
docker exec -it food_delivery_postgres psql -U postgres -d food_delivery
```

Check event metrics:

```sql
SELECT *
FROM analytics.customer_app_event_metrics
ORDER BY metric_name;
```

Check funnel metrics:

```sql
SELECT *
FROM analytics.customer_funnel_metrics
ORDER BY metric_name;
```

Check session state:

```sql
SELECT *
FROM analytics.customer_app_session_state
ORDER BY updated_at DESC
LIMIT 10;
```

Exit:

```sql
\q
```

## Step 9: Stop Consumer

Press:

```text
CTRL + C
```

## Step 10: Commit Changes

```bash
git status
git add .
git commit -m "Add customer app metrics Kafka consumer"
git push
```

## Troubleshooting

### Error: No module named confluent_kafka

Run:

```bash
python -m pip install confluent-kafka
```

### Error: No module named sqlalchemy

Run:

```bash
python -m pip install sqlalchemy psycopg2-binary
```

### Error: No module named src

Run the script using module mode from the project root:

```bash
python -m src.consumers.customer_app_metrics_consumer
```

Do not run:

```bash
python src/consumers/customer_app_metrics_consumer.py
```

### Consumer is running but no metrics update

Make sure the producer is running in another terminal:

```bash
python -m src.producers.customer_app_event_producer
```

### PostgreSQL table does not exist

Run:

```bash
docker exec -i food_delivery_postgres psql \
  -U postgres \
  -d food_delivery < sql/create_customer_app_metrics_tables.sql
```
