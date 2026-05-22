# Milestone 9 Runbook

## Step 1: Make Sure Kafka Is Running

```bash
docker compose up -d
```

Check:

```bash
docker ps
```

Expected containers:

```text
food_delivery_kafka
food_delivery_zookeeper
food_delivery_postgres
```

## Step 2: Make Sure Kafka Topics Exist

```bash
./docker/scripts/create_kafka_topics.sh
```

## Step 3: Install PySpark

```bash
python -m pip install pyspark pyarrow
```

If using `python3`:

```bash
python3 -m pip install pyspark pyarrow
```

## Step 4: Create Spark File

Create:

```text
src/spark/bronze_structured_streaming.py
```

Also make sure this package file exists:

```bash
touch src/spark/__init__.py
```

## Step 5: Start Spark Streaming Job

Open Terminal 1:

```bash
python -m src.spark.bronze_structured_streaming
```

The Spark job will wait for Kafka events.

## Step 6: Run Producers

Open Terminal 2:

```bash
python -m src.producers.run_all_producers
```

Or run producers separately:

```bash
python -m src.producers.coordinated_order_lifecycle_producer
python -m src.producers.customer_app_event_producer
```

## Step 7: Check Bronze Spark Files

Run:

```bash
find data_lake/bronze_spark -type f | sort
```

You should see Parquet files.

## Step 8: Check Checkpoint Files

Run:

```bash
find data_lake/checkpoints/bronze_spark -type f | head
```

## Step 9: Inspect Parquet Files

You can inspect with Python:

```bash
python - <<'PY'
import pandas as pd
from pathlib import Path

files = list(Path("data_lake/bronze_spark").rglob("*.parquet"))

print(f"Parquet files found: {len(files)}")

if files:
    df = pd.read_parquet(files[0])
    print(df.head())
PY
```

## Step 10: Stop Spark Job

Press:

```text
CTRL + C
```

## Step 11: Commit Changes

```bash
git status
git add .
git commit -m "Add Spark Structured Streaming Bronze ingestion"
git push
```

## Troubleshooting

### Error: No module named pyspark

Run:

```bash
python -m pip install pyspark
```

### Error: No module named src

Run from project root using module mode:

```bash
python -m src.spark.bronze_structured_streaming
```

Do not run:

```bash
python src/spark/bronze_structured_streaming.py
```

### Kafka package missing in Spark

The Spark job needs the Kafka connector package.

The code configures:

```text
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1
```

If your PySpark version is different, match the connector version with your Spark version.

### No files written

Start the Spark job first, then run producers.

Also check that Kafka is running and topics exist.

### Spark starts but exits immediately

Check that the script includes:

```python
query.awaitTermination()
```

Structured Streaming jobs need to stay alive.
