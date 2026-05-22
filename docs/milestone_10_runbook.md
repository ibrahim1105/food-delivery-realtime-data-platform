# Milestone 10 Runbook

## Step 1: Make Sure PySpark Is Installed

```bash
python -m pip install pyspark pyarrow
```

Check:

```bash
python -c "import pyspark; print(pyspark.__version__)"
```

## Step 2: Make Sure Bronze Spark Data Exists

Run:

```bash
find data_lake/bronze_spark -type f | sort
```

You should see Parquet files.

If no files exist, complete Milestone 9 first.

## Step 3: Create Silver Script

Create:

```text
src/spark/silver_cleaning_validation.py
```

## Step 4: Run Silver Job

From the project root:

```bash
python -m src.spark.silver_cleaning_validation
```

## Step 5: Check Silver Output

Run:

```bash
find data_lake/silver -type f | sort
```

Expected folders:

```text
data_lake/silver/order_events/valid/
data_lake/silver/order_events/rejected/
data_lake/silver/payment_events/valid/
data_lake/silver/payment_events/rejected/
```

## Step 6: Inspect Silver Valid Data

Example:

```bash
python - <<'PY'
import pandas as pd
from pathlib import Path

files = list(Path("data_lake/silver/order_events/valid").rglob("*.parquet"))

print(f"Valid order files: {len(files)}")

if files:
    df = pd.read_parquet(files[0])
    print(df.head())
PY
```

## Step 7: Inspect Silver Rejected Data

Example:

```bash
python - <<'PY'
import pandas as pd
from pathlib import Path

files = list(Path("data_lake/silver/order_events/rejected").rglob("*.parquet"))

print(f"Rejected order files: {len(files)}")

if files:
    df = pd.read_parquet(files[0])
    print(df.head())
PY
```

## Step 8: Commit Changes

```bash
git status
git add src/spark/silver_cleaning_validation.py docs/
git commit -m "Add Silver cleaning and validation with PySpark"
git push
```

## Troubleshooting

### Error: Java gateway exited

Spark still needs Java.

Check:

```bash
java -version
echo $JAVA_HOME
```

### Error: Bronze path does not exist

Milestone 9 did not generate Bronze Spark data yet.

Run the Spark Bronze ingestion first.

### Error: No module named pyspark

Run:

```bash
python -m pip install pyspark pyarrow
```

### Silver folders are empty

Check whether Bronze Spark files actually contain records.

Run:

```bash
find data_lake/bronze_spark -name "*.parquet" | head
```
