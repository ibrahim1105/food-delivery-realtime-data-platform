from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator


PROJECT_ROOT = "/opt/airflow/project"
DBT_PROJECT_DIR = f"{PROJECT_ROOT}/dbt_food_delivery"


default_args = {
    "owner": "ibrahim",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


with DAG(
    dag_id="food_delivery_batch_pipeline",
    description="Orchestrates Silver, Gold, PostgreSQL load, and dbt tasks for food delivery platform.",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["food-delivery", "spark", "dbt", "postgres"],
) as dag:

    start = EmptyOperator(
        task_id="start",
    )

    run_silver_cleaning_validation = BashOperator(
        task_id="run_silver_cleaning_validation",
        bash_command=f"""
        cd {PROJECT_ROOT} &&
        python -m src.spark.silver_cleaning_validation
        """,
    )

    run_gold_aggregations = BashOperator(
        task_id="run_gold_aggregations",
        bash_command=f"""
        cd {PROJECT_ROOT} &&
        python -m src.spark.gold_aggregations
        """,
    )

    load_gold_to_postgres = BashOperator(
        task_id="load_gold_to_postgres",
        bash_command=f"""
        cd {PROJECT_ROOT} &&
        python -m src.loaders.load_gold_to_postgres
        """,
        env={
            "POSTGRES_HOST": "postgres",
            "POSTGRES_PORT": "5432",
            "POSTGRES_DB": "food_delivery",
            "POSTGRES_USER": "postgres",
            "POSTGRES_PASSWORD": "postgres",
        },
    )

    run_dbt_models = BashOperator(
        task_id="run_dbt_models",
        bash_command=f"""
        cd {DBT_PROJECT_DIR} &&
        dbt run --profiles-dir /opt/airflow/.dbt
        """,
    )

    run_dbt_tests = BashOperator(
        task_id="run_dbt_tests",
        bash_command=f"""
        cd {DBT_PROJECT_DIR} &&
        dbt test --profiles-dir /opt/airflow/.dbt
        """,
    )

    end = EmptyOperator(
        task_id="end",
    )

    (
        start
        >> run_silver_cleaning_validation
        >> run_gold_aggregations
        >> load_gold_to_postgres
        >> run_dbt_models
        >> run_dbt_tests
        >> end
    )