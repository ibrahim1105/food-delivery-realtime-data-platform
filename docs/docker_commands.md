# Docker Commands Guide

## Start All Services

```bash
docker compose up -d
```

Starts all services in the background.

---

## Check Running Containers

```bash
docker ps
```

Shows running containers.

---

## View All Containers

```bash
docker ps -a
```

Shows running and stopped containers.

---

## Stop Services

```bash
docker compose stop
```

Stops containers but keeps them available to start again.

---

## Start Stopped Services

```bash
docker compose start
```

Starts previously stopped containers.

---

## Stop and Remove Services

```bash
docker compose down
```

Stops and removes containers and Docker network.

---

## Full Reset

```bash
docker compose down -v
```

Stops containers and deletes volumes.

This deletes PostgreSQL data, so use carefully.

---

## View Kafka Logs

```bash
docker compose logs -f kafka
```

Use this if Kafka has issues.

---

## View PostgreSQL Logs

```bash
docker compose logs -f postgres
```

Use this if PostgreSQL has issues.

---

## List Kafka Topics

```bash
docker exec food_delivery_kafka kafka-topics --bootstrap-server localhost:9092 --list
```

---

## Open PostgreSQL Shell

```bash
docker exec -it food_delivery_postgres psql -U postgres -d food_delivery
```

Exit with:

```sql
\q
```

---

## Common Issue: Docker Desktop Not Running

If you see:

```text
Cannot connect to the Docker daemon
```

Open Docker Desktop first.

---

## Common Issue: Port Already in Use

If port 9092 or 5434 is already used, Docker may fail.

Kafka uses:

```text
localhost:9092
```

PostgreSQL uses:

```text
localhost:5434
```
