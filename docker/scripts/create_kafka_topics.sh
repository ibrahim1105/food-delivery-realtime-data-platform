#!/bin/bash
set -e

echo "Creating Kafka topics for Food Delivery Real-Time Data Platform..."

KAFKA_CONTAINER="food_delivery_kafka"
BOOTSTRAP_SERVER="localhost:9092"

TOPICS=(
  "order_events"
  "payment_events"
  "rider_location_events"
  "customer_app_events"
  "restaurant_events"
  "delivery_status_events"
)

for TOPIC in "${TOPICS[@]}"
do
  echo "Creating topic: $TOPIC"
  docker exec "$KAFKA_CONTAINER" kafka-topics \
    --bootstrap-server "$BOOTSTRAP_SERVER" \
    --create \
    --if-not-exists \
    --topic "$TOPIC" \
    --partitions 3 \
    --replication-factor 1
done

echo "Kafka topics created successfully."
docker exec "$KAFKA_CONTAINER" kafka-topics --bootstrap-server "$BOOTSTRAP_SERVER" --list
