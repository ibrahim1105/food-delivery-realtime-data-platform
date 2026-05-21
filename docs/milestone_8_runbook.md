# Milestone 8 Runbook

## Step 1: Make Sure Kafka Is Running

```bash
docker compose up -d
```

Check:

```bash
docker ps
```

Expected:

```text
food_delivery_kafka
food_delivery_postgres
food_delivery_zookeeper
```

## Step 2: Make Sure Kafka Topics Exist

```bash
./docker/scripts/create_kafka_topics.sh
```

## Step 3: Install Required Packages

```bash
python -m pip install confluent-kafka python-dotenv
```

If using `python3`:

```bash
python3 -m pip install confluent-kafka python-dotenv
```

## Step 4: Create Bronze Consumer File

Create:

```text
src/consumers/bronze_kafka_file_sink_consumer.py
```

## Step 5: Run Bronze Consumer

Open Terminal 1:

```bash
python -m src.consumers.bronze_kafka_file_sink_consumer
```

The consumer will wait for Kafka events.

## Step 6: Run Producers

Open Terminal 2:

```bash
python -m src.producers.run_all_producers
```

Or run separately:

```bash
python -m src.producers.coordinated_order_lifecycle_producer
python -m src.producers.customer_app_event_producer
```

## Step 7: Check Bronze Files

Run:

```bash
find data_lake/bronze -type f | sort
```

You should see files like:

```text
data_lake/bronze/order_events/ingestion_date=2026-05-21/hour=14/events.jsonl
```

## Step 8: Inspect Bronze Data

Run:

```bash
head -n 3 data_lake/bronze/order_events/ingestion_date=*/hour=*/events.jsonl
```

Or:

```bash
tail -n 5 data_lake/bronze/order_events/ingestion_date=*/hour=*/events.jsonl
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
git commit -m "Add Bronze Kafka file sink consumer"
git push
```

## Troubleshooting

### Error: No module named confluent_kafka

Run:

```bash
python -m pip install confluent-kafka
```

### Error: No module named src

Run from project root using module mode:

```bash
python -m src.consumers.bronze_kafka_file_sink_consumer
```

Do not run:

```bash
python src/consumers/bronze_kafka_file_sink_consumer.py
```

### No files are written

Make sure producers are running after the Bronze consumer starts.

Also make sure the consumer group starts from latest messages, so it only captures new messages produced after it starts.

### Old events not captured

This is expected because the consumer uses `auto.offset.reset=latest`.

If you want to capture old Kafka messages, change the consumer group id and set `auto.offset.reset=earliest`.
