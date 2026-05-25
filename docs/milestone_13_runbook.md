# Milestone 13 Runbook

## Step 1: Create DAG Folder

From the project root:

```bash
mkdir -p dags
```

## Step 2: Create Airflow DAG File

Create:

```text
dags/food_delivery_batch_pipeline_dag.py
```

## Step 3: Add Airflow Services to Docker Compose

Update `docker-compose.yml` by adding Airflow services:

```text
airflow-init
airflow-webserver
airflow-scheduler
```

## Step 4: Create Airflow Environment Variables

Make sure `.env` contains:

```text
AIRFLOW_UID=50000
```

If missing, run:

```bash
echo "AIRFLOW_UID=50000" >> .env
```

## Step 5: Initialise Airflow

Run:

```bash
docker compose up airflow-init
```

## Step 6: Start Airflow

Run:

```bash
docker compose up -d airflow-webserver airflow-scheduler
```

## Step 7: Open Airflow UI

Open:

```text
http://localhost:8080
```

Default login:

```text
username: airflow
password: airflow
```

## Step 8: Find DAG

Look for:

```text
food_delivery_batch_pipeline
```

## Step 9: Trigger DAG Manually

Click the play button in Airflow UI.

## Step 10: Monitor Tasks

Open each task and check logs.

Expected task order:

```text
start
run_silver_cleaning_validation
run_gold_aggregations
load_gold_to_postgres
run_dbt_models
run_dbt_tests
end
```

## Step 11: Check Outputs

Check Gold files:

```bash
find data_lake/gold -type f | sort
```

Check PostgreSQL gold tables:

```bash
docker exec -it food_delivery_postgres psql -U postgres -d food_delivery
```

Inside PostgreSQL:

```sql
\dt gold.*
\dv marts.*
```

## Step 12: Commit Changes

```bash
git status
git add dags/ docker-compose.yml docs/
git commit -m "Add Airflow orchestration for batch pipeline"
git push
```

## Troubleshooting

### Airflow UI does not open

Check containers:

```bash
docker ps
```

Check logs:

```bash
docker compose logs -f airflow-webserver
```

### DAG does not appear

Check that the DAG file is inside:

```text
dags/
```

Then restart scheduler:

```bash
docker compose restart airflow-scheduler
```

### Task fails with module import error

Make sure the project root is mounted correctly inside the Airflow containers.

### dbt task fails

Check that dbt is installed inside the Airflow container.

If not, install dbt in the Airflow image or use a custom Dockerfile.
