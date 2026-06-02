import os
from dataclasses import dataclass
from typing import Optional

from sqlalchemy import create_engine, text


@dataclass
class DataQualityCheckResult:
    check_name: str
    check_category: str
    target_schema: str
    target_table: str
    target_column: Optional[str]
    status: str
    actual_value: Optional[float]
    expected_condition: str
    message: str


def get_postgres_url():
    """
    Build PostgreSQL connection URL.

    Local Mac:
        host=localhost
        port=5434

    Inside Docker/Airflow:
        host=postgres
        port=5432
    """

    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5434")
    database = os.getenv("POSTGRES_DB", "food_delivery")
    user = os.getenv("POSTGRES_USER", "postgres")
    password = os.getenv("POSTGRES_PASSWORD", "postgres")

    return f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{database}"


def create_postgres_engine():
    return create_engine(get_postgres_url())


def insert_check_result(engine, result: DataQualityCheckResult):
    """
    Insert one data quality check result.
    """

    query = text(
        """
        INSERT INTO monitoring.data_quality_check_results (
            check_name,
            check_category,
            target_schema,
            target_table,
            target_column,
            status,
            actual_value,
            expected_condition,
            message
        )
        VALUES (
            :check_name,
            :check_category,
            :target_schema,
            :target_table,
            :target_column,
            :status,
            :actual_value,
            :expected_condition,
            :message
        );
        """
    )

    with engine.begin() as connection:
        connection.execute(
            query,
            {
                "check_name": result.check_name,
                "check_category": result.check_category,
                "target_schema": result.target_schema,
                "target_table": result.target_table,
                "target_column": result.target_column,
                "status": result.status,
                "actual_value": result.actual_value,
                "expected_condition": result.expected_condition,
                "message": result.message,
            },
        )


def insert_alert_for_failed_check(engine, result: DataQualityCheckResult):
    """
    Insert alert for failed or warning checks.
    """

    if result.status not in ["FAIL", "WARN"]:
        return

    severity = "HIGH" if result.status == "FAIL" else "MEDIUM"

    query = text(
        """
        INSERT INTO monitoring.pipeline_alerts (
            alert_name,
            alert_category,
            severity,
            message,
            source_check_name
        )
        VALUES (
            :alert_name,
            :alert_category,
            :severity,
            :message,
            :source_check_name
        );
        """
    )

    with engine.begin() as connection:
        connection.execute(
            query,
            {
                "alert_name": f"{result.status}: {result.check_name}",
                "alert_category": result.check_category,
                "severity": severity,
                "message": result.message,
                "source_check_name": result.check_name,
            },
        )


def table_exists(engine, schema_name, table_name):
    """
    Check whether a PostgreSQL table exists.
    """

    query = text(
        """
        SELECT COUNT(*) AS table_count
        FROM information_schema.tables
        WHERE table_schema = :schema_name
          AND table_name = :table_name;
        """
    )

    with engine.begin() as connection:
        value = connection.execute(
            query,
            {
                "schema_name": schema_name,
                "table_name": table_name,
            },
        ).scalar()

    return value > 0


def get_table_row_count(engine, schema_name, table_name):
    """
    Get row count for a table.
    """

    query = text(f"SELECT COUNT(*) FROM {schema_name}.{table_name};")

    with engine.begin() as connection:
        return connection.execute(query).scalar()


def get_single_numeric_value(engine, query_text):
    """
    Execute a query that returns one numeric value.
    """

    with engine.begin() as connection:
        value = connection.execute(text(query_text)).scalar()

    if value is None:
        return None

    return float(value)


def run_row_count_check(engine, schema_name, table_name, minimum_rows=1):
    """
    Check that a table exists and has at least a minimum number of rows.
    """

    check_name = f"{schema_name}.{table_name} row count check"

    if not table_exists(engine, schema_name, table_name):
        return DataQualityCheckResult(
            check_name=check_name,
            check_category="DATA_AVAILABILITY",
            target_schema=schema_name,
            target_table=table_name,
            target_column=None,
            status="FAIL",
            actual_value=0,
            expected_condition=f"table exists and row_count >= {minimum_rows}",
            message=f"{schema_name}.{table_name} does not exist.",
        )

    row_count = get_table_row_count(engine, schema_name, table_name)

    status = "PASS" if row_count >= minimum_rows else "FAIL"

    return DataQualityCheckResult(
        check_name=check_name,
        check_category="DATA_AVAILABILITY",
        target_schema=schema_name,
        target_table=table_name,
        target_column=None,
        status=status,
        actual_value=row_count,
        expected_condition=f"row_count >= {minimum_rows}",
        message=(
            f"{schema_name}.{table_name} has {row_count} rows."
            if status == "PASS"
            else f"{schema_name}.{table_name} has only {row_count} rows."
        ),
    )


def run_metric_minimum_check(
    engine,
    check_name,
    schema_name,
    table_name,
    column_name,
    query_text,
    minimum_value,
):
    """
    Run a numeric metric threshold check.
    """

    if not table_exists(engine, schema_name, table_name):
        return DataQualityCheckResult(
            check_name=check_name,
            check_category="BUSINESS_METRIC",
            target_schema=schema_name,
            target_table=table_name,
            target_column=column_name,
            status="FAIL",
            actual_value=None,
            expected_condition=f"{column_name} >= {minimum_value}",
            message=f"{schema_name}.{table_name} does not exist.",
        )

    actual_value = get_single_numeric_value(engine, query_text)

    if actual_value is None:
        status = "FAIL"
        message = f"{column_name} is null."
    elif actual_value >= minimum_value:
        status = "PASS"
        message = f"{column_name} is healthy. Actual value: {actual_value}."
    else:
        status = "FAIL"
        message = (
            f"{column_name} failed threshold. "
            f"Actual value: {actual_value}, expected >= {minimum_value}."
        )

    return DataQualityCheckResult(
        check_name=check_name,
        check_category="BUSINESS_METRIC",
        target_schema=schema_name,
        target_table=table_name,
        target_column=column_name,
        status=status,
        actual_value=actual_value,
        expected_condition=f"{column_name} >= {minimum_value}",
        message=message,
    )


def run_all_data_quality_checks():
    """
    Run all data quality checks and store results.
    """

    print("Starting data quality checks...")

    engine = create_postgres_engine()

    checks = []

    # Data availability checks on Gold tables.
    gold_tables = [
        "order_summary",
        "payment_summary",
        "customer_funnel_summary",
        "rider_performance_summary",
        "restaurant_order_summary",
        "restaurant_decision_summary",
    ]

    for table_name in gold_tables:
        checks.append(
            run_row_count_check(
                engine=engine,
                schema_name="gold",
                table_name=table_name,
                minimum_rows=1,
            )
        )

    # Business metric checks.
    checks.append(
        run_metric_minimum_check(
            engine=engine,
            check_name="Total orders should be greater than zero",
            schema_name="gold",
            table_name="order_summary",
            column_name="total_orders",
            query_text="SELECT total_orders FROM gold.order_summary LIMIT 1;",
            minimum_value=1,
        )
    )

    checks.append(
        run_metric_minimum_check(
            engine=engine,
            check_name="Total revenue should not be negative",
            schema_name="gold",
            table_name="order_summary",
            column_name="total_revenue",
            query_text="SELECT total_revenue FROM gold.order_summary LIMIT 1;",
            minimum_value=0,
        )
    )

    checks.append(
        run_metric_minimum_check(
            engine=engine,
            check_name="Payment count should not be negative",
            schema_name="gold",
            table_name="payment_summary",
            column_name="payment_count",
            query_text="SELECT COALESCE(SUM(payment_count), 0) FROM gold.payment_summary;",
            minimum_value=0,
        )
    )

    checks.append(
        run_metric_minimum_check(
            engine=engine,
            check_name="Delivered count should not be negative",
            schema_name="gold",
            table_name="rider_performance_summary",
            column_name="delivered_count",
            query_text="SELECT COALESCE(SUM(delivered_count), 0) FROM gold.rider_performance_summary;",
            minimum_value=0,
        )
    )

    # Persist results and alerts.
    for result in checks:
        insert_check_result(engine, result)
        insert_alert_for_failed_check(engine, result)

        print(
            f"{result.status} | {result.check_name} | "
            f"actual={result.actual_value} | {result.message}"
        )

    print("Data quality checks completed.")


if __name__ == "__main__":
    run_all_data_quality_checks()