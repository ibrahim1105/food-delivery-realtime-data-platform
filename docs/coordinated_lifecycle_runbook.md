# Coordinated Order Lifecycle Producer Runbook

## Step 1: Make Sure Kafka Is Running

```bash
docker compose up -d
```

## Step 2: Make Sure Kafka Topics Exist

```bash
./docker/scripts/create_kafka_topics.sh
```

## Step 3: Make Sure Python Packages Are Installed

```bash
python -m pip install pandas numpy faker confluent-kafka python-dotenv
```

## Step 4: Make Sure Reference Data Exists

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

If missing:

```bash
python -m src.utils.generate_reference_data
```

## Step 5: Create the Lifecycle Producer File

Create:

```text
src/producers/coordinated_order_lifecycle_producer.py
```

## Step 6: Run the Lifecycle Producer

Run from the project root:

```bash
python -m src.producers.coordinated_order_lifecycle_producer
```

Expected output:

```text
Starting coordinated order lifecycle producer...
Completed lifecycle for order_id=ORD00000001
Completed lifecycle for order_id=ORD00000002
```

## Step 7: Check Order Events

```bash
docker exec -it food_delivery_kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic order_events \
  --from-beginning \
  --max-messages 5
```

## Step 8: Check Payment Events

```bash
docker exec -it food_delivery_kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic payment_events \
  --from-beginning \
  --max-messages 5
```

## Step 9: Check Delivery Status Events

```bash
docker exec -it food_delivery_kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic delivery_status_events \
  --from-beginning \
  --max-messages 10
```

## Step 10: Commit Changes

```bash
git status
git add .
git commit -m "Add coordinated order lifecycle Kafka producer"
git push
```
