from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator


PROJECT_ROOT = "/opt/airflow/project"


default_args = {
    "owner": "ibrahim",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


with DAG(
    dag_id="food_delivery_data_quality_pipeline",
    description="Runs data quality checks, pipeline monitoring, and alert generation.",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["food-delivery", "data-quality", "monitoring", "alerts"],
) as dag:

    start = EmptyOperator(
        task_id="start",
    )

    run_data_quality_checks = BashOperator(
        task_id="run_data_quality_checks",
        bash_command=f"""
        cd {PROJECT_ROOT} &&
        python -m src.validation.data_quality_checks
        """,
        env={
            "POSTGRES_HOST": "postgres",
            "POSTGRES_PORT": "5432",
            "POSTGRES_DB": "food_delivery",
            "POSTGRES_USER": "postgres",
            "POSTGRES_PASSWORD": "postgres",
        },
    )

    run_pipeline_monitoring_checks = BashOperator(
        task_id="run_pipeline_monitoring_checks",
        bash_command=f"""
        cd {PROJECT_ROOT} &&
        python -m src.validation.pipeline_monitoring_checks
        """,
        env={
            "POSTGRES_HOST": "postgres",
            "POSTGRES_PORT": "5432",
            "POSTGRES_DB": "food_delivery",
            "POSTGRES_USER": "postgres",
            "POSTGRES_PASSWORD": "postgres",
        },
    )

    end = EmptyOperator(
        task_id="end",
    )

    (
        start
        >> run_data_quality_checks
        >> run_pipeline_monitoring_checks
        >> end
    )