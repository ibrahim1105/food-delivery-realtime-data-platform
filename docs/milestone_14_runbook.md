# Milestone 14 Runbook

## Step 1: Create Monitoring Tables

Create:

```text
sql/create_monitoring_quality_tables.sql
```

Run:

```bash
docker exec -i food_delivery_postgres psql \
  -U postgres \
  -d food_delivery < sql/create_monitoring_quality_tables.sql
```

## Step 2: Create Validation Package

Run:

```bash
mkdir -p src/validation
touch src/validation/__init__.py
```

## Step 3: Create Data Quality Script

Create:

```text
src/validation/data_quality_checks.py
```

## Step 4: Create Pipeline Monitoring Script

Create:

```text
src/validation/pipeline_monitoring_checks.py
```

## Step 5: Install Required Packages

```bash
python -m pip install pandas sqlalchemy psycopg2-binary python-dotenv
```

## Step 6: Run Data Quality Checks

From the project root:

```bash
python -m src.validation.data_quality_checks
```

## Step 7: Run Pipeline Monitoring Checks

```bash
python -m src.validation.pipeline_monitoring_checks
```

## Step 8: Check Results in PostgreSQL

Open PostgreSQL:

```bash
docker exec -it food_delivery_postgres psql -U postgres -d food_delivery
```

Run:

```sql
SELECT * FROM monitoring.data_quality_check_results
ORDER BY checked_at DESC
LIMIT 20;

SELECT * FROM monitoring.pipeline_health_summary
ORDER BY created_at DESC
LIMIT 10;

SELECT * FROM monitoring.pipeline_alerts
ORDER BY created_at DESC
LIMIT 20;
```

Exit:

```sql
\q
```

## Step 9: Create Airflow Data Quality DAG

Create:

```text
dags/food_delivery_data_quality_dag.py
```

## Step 10: Restart Airflow Scheduler

```bash
docker compose restart airflow-scheduler
```

## Step 11: Open Airflow UI

Open:

```text
http://localhost:8080
```

Find:

```text
food_delivery_data_quality_pipeline
```

## Step 12: Trigger DAG Manually

Trigger the DAG and check task logs.

## Step 13: Commit Changes

```bash
git status
git add sql/create_monitoring_quality_tables.sql src/validation/ dags/ docs/
git commit -m "Add data quality monitoring and alerts"
git push
```

## Troubleshooting

### PostgreSQL connection error locally

Use:

```text
host: localhost
port: 5434
```

### PostgreSQL connection error inside Airflow Docker

Use:

```text
host: postgres
port: 5432
```

### No Gold tables found

Run Milestone 12 first.

### No monitoring results inserted

Check that the `monitoring` schema and tables exist.

### Airflow DAG does not appear

Restart scheduler:

```bash
docker compose restart airflow-scheduler
```
