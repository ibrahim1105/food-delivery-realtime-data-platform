# Milestone 11 Runbook

## Step 1: Make Sure PySpark Is Installed

```bash
python -m pip install pyspark pyarrow
```

Check:

```bash
python -c "import pyspark; print(pyspark.__version__)"
```

## Step 2: Make Sure Silver Data Exists

Run:

```bash
find data_lake/silver -type f | sort
```

Expected folders:

```text
data_lake/silver/order_events/valid/
data_lake/silver/payment_events/valid/
data_lake/silver/customer_app_events/valid/
data_lake/silver/delivery_status_events/valid/
data_lake/silver/restaurant_events/valid/
data_lake/silver/rider_location_events/valid/
```

If Silver data does not exist, complete Milestone 10 first.

## Step 3: Create Gold Script

Create:

```text
src/spark/gold_aggregations.py
```

## Step 4: Run Gold Job

From the project root:

```bash
python -m src.spark.gold_aggregations
```

## Step 5: Check Gold Output

Run:

```bash
find data_lake/gold -type f | sort
```

Expected folders:

```text
data_lake/gold/order_summary/
data_lake/gold/payment_summary/
data_lake/gold/customer_funnel_summary/
data_lake/gold/rider_performance_summary/
data_lake/gold/restaurant_performance_summary/
```

## Step 6: Inspect Gold Data

Example:

```bash
python - <<'PY'
import pandas as pd
from pathlib import Path

files = list(Path("data_lake/gold/order_summary").rglob("*.parquet"))

print(f"Gold order summary files: {len(files)}")

if files:
    df = pd.read_parquet(files[0])
    print(df.head())
PY
```

## Step 7: Commit Changes

```bash
git status
git add src/spark/gold_aggregations.py docs/
git commit -m "Add Gold aggregations with PySpark"
git push
```

## Troubleshooting

### Error: Silver path does not exist

Run Milestone 10 first.

### Error: No module named pyspark

Run:

```bash
python -m pip install pyspark pyarrow
```

### Java gateway error

Check Java:

```bash
java -version
echo $JAVA_HOME
```

### Some Gold datasets are missing

That usually means the related Silver valid dataset is missing or empty.
