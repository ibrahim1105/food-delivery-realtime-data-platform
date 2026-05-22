# Milestone 12 Runbook

## Step 1: Make Sure Gold Data Exists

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
data_lake/gold/restaurant_order_summary/
data_lake/gold/restaurant_decision_summary/
```

If Gold data does not exist, complete Milestone 11 first.

## Step 2: Make Sure PostgreSQL Is Running

```bash
docker compose up -d postgres
```

Check:

```bash
docker ps
```

Expected container:

```text
food_delivery_postgres
```

## Step 3: Install Required Python Packages

```bash
python -m pip install pandas pyarrow sqlalchemy psycopg2-binary python-dotenv
```

## Step 4: Create Gold Schema SQL File

Create:

```text
sql/create_gold_schema.sql
```

Then run:

```bash
docker exec -i food_delivery_postgres psql \
  -U postgres \
  -d food_delivery < sql/create_gold_schema.sql
```

## Step 5: Create Gold Loader Script

Create:

```text
src/loaders/load_gold_to_postgres.py
```

Also create the package file:

```bash
mkdir -p src/loaders
touch src/loaders/__init__.py
```

## Step 6: Run Gold Loader

From the project root:

```bash
python -m src.loaders.load_gold_to_postgres
```

## Step 7: Check PostgreSQL Gold Tables

Open PostgreSQL:

```bash
docker exec -it food_delivery_postgres psql -U postgres -d food_delivery
```

List tables:

```sql
\dt gold.*
```

Check rows:

```sql
SELECT COUNT(*) FROM gold.order_summary;
SELECT COUNT(*) FROM gold.payment_summary;
SELECT COUNT(*) FROM gold.customer_funnel_summary;
SELECT COUNT(*) FROM gold.rider_performance_summary;
```

Exit:

```sql
\q
```

## Step 8: Install dbt

```bash
python -m pip install dbt-core dbt-postgres
```

## Step 9: Create dbt Project Files

Create:

```text
dbt_food_delivery/dbt_project.yml
dbt_food_delivery/profiles.yml.example
dbt_food_delivery/models/sources.yml
dbt_food_delivery/models/gold/mart_order_summary.sql
dbt_food_delivery/models/gold/mart_payment_summary.sql
dbt_food_delivery/models/gold/mart_customer_funnel_summary.sql
dbt_food_delivery/models/gold/mart_rider_performance_summary.sql
dbt_food_delivery/models/gold/schema.yml
```

## Step 10: Configure dbt Profile

Create local dbt profile folder if missing:

```bash
mkdir -p ~/.dbt
```

Copy the profile example:

```bash
cp dbt_food_delivery/profiles.yml.example ~/.dbt/profiles.yml
```

## Step 11: Test dbt Connection

```bash
cd dbt_food_delivery
dbt debug
```

## Step 12: Run dbt Models

```bash
dbt run
```

## Step 13: Run dbt Tests

```bash
dbt test
```

## Step 14: Check dbt Output in PostgreSQL

Open PostgreSQL:

```bash
docker exec -it food_delivery_postgres psql -U postgres -d food_delivery
```

Check dbt-created models:

```sql
\dt marts.*
```

or:

```sql
\dv marts.*
```

depending on whether the models are materialized as tables or views.

## Step 15: Commit Changes

```bash
git status
git add .
git commit -m "Load Gold outputs to PostgreSQL and add dbt foundation"
git push
```

## Troubleshooting

### Gold Parquet files missing

Run Milestone 11 first.

### `pyarrow` missing

Run:

```bash
python -m pip install pyarrow
```

### PostgreSQL connection error

Check Docker:

```bash
docker ps
```

Make sure PostgreSQL is exposed on:

```text
localhost:5434
```

### dbt profile error

Check:

```bash
cat ~/.dbt/profiles.yml
```

Make sure database, host, user, password, and port match your Docker PostgreSQL setup.

### dbt says source not found

Make sure `models/sources.yml` exists and the source schema/table names match PostgreSQL.
