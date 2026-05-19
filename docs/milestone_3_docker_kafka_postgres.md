# Milestone 3: Dockerise Kafka and PostgreSQL

## Objective

The goal of this milestone is to create the infrastructure foundation for the Food Delivery Real-Time Data Platform.

We are setting up two important services:

```text
Kafka      → real-time event streaming
PostgreSQL → serving database for metrics, alerts, and dashboard data
```

Both services will run using Docker Compose.

---

## Layman's Explanation

Think of the platform like a food delivery control room.

Kafka is the live message system. Every time something happens, such as an order being created or a payment failing, that event goes into Kafka.

PostgreSQL is the organised database where we will store useful metrics for dashboards and monitoring.

Docker is the tool that lets us run these services locally without installing everything manually.

---

## Services Added

This milestone adds:

```text
zookeeper
kafka
postgres
```

### Zookeeper

Kafka traditionally uses Zookeeper to coordinate the Kafka broker. For this learning project, Kafka with Zookeeper is simple and reliable.

### Kafka

Kafka stores real-time event streams in topics.

### PostgreSQL

PostgreSQL stores reference data, analytics metrics, alerts, and monitoring information.

---

## Kafka Topics

We create these topics:

```text
order_events
payment_events
rider_location_events
customer_app_events
restaurant_events
delivery_status_events
```

Each topic is a separate event stream.

---

## PostgreSQL Schemas

We create these schemas:

```text
reference
raw
staging
analytics
monitoring
```

### reference

Stores master data such as customers, restaurants, menu items, and riders.

### raw

Can store raw event data if needed.

### staging

Stores cleaned or intermediate data.

### analytics

Stores dashboard-ready metrics.

### monitoring

Stores alerts, logs, and quality checks.

---

## Files Added

```text
docker-compose.yml
.env.example
docker/scripts/create_kafka_topics.sh
docker/scripts/init_postgres.sh
sql/create_postgres_schemas.sql
src/utils/check_kafka_connection.py
src/utils/check_postgres_connection.py
docs/milestone_3_docker_kafka_postgres.md
docs/docker_commands.md
```

---

## Step 1: Start Services

```bash
docker compose up -d
```

---

## Step 2: Check Containers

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

## Step 3: Create Kafka Topics

```bash
chmod +x docker/scripts/create_kafka_topics.sh
./docker/scripts/create_kafka_topics.sh
```

---

## Step 4: Create PostgreSQL Schemas

```bash
chmod +x docker/scripts/init_postgres.sh
./docker/scripts/init_postgres.sh
```

---

## Step 5: Test Kafka

```bash
python src/utils/check_kafka_connection.py
```

---

## Step 6: Test PostgreSQL

```bash
python src/utils/check_postgres_connection.py
```

---

## Important Networking Concept

From your Mac:

```text
Kafka: localhost:9092
PostgreSQL: localhost:5434
```

From another Docker container:

```text
Kafka: kafka:29092
PostgreSQL: postgres:5432
```

This matters because local scripts and Docker services use different host names.

---

## Completion Checklist

Milestone 3 is complete when:

```text
Docker Compose starts successfully
Kafka container is running
PostgreSQL container is running
Kafka topics are created
PostgreSQL schemas are created
Kafka connection test passes
PostgreSQL connection test passes
```
