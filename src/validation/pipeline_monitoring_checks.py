import os

from sqlalchemy import create_engine, text


def get_postgres_url():
    """
    Build PostgreSQL connection URL.
    """

    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5434")
    database = os.getenv("POSTGRES_DB", "food_delivery")
    user = os.getenv("POSTGRES_USER", "postgres")
    password = os.getenv("POSTGRES_PASSWORD", "postgres")

    return f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{database}"


def create_postgres_engine():
    return create_engine(get_postgres_url())


def get_latest_check_summary(engine):
    """
    Summarise recent data quality checks.

    For simplicity, this summarises checks from the last 30 minutes.
    """

    query = text(
        """
        SELECT
            COUNT(*) AS total_checks,
            SUM(CASE WHEN status = 'PASS' THEN 1 ELSE 0 END) AS passed_checks,
            SUM(CASE WHEN status = 'WARN' THEN 1 ELSE 0 END) AS warning_checks,
            SUM(CASE WHEN status = 'FAIL' THEN 1 ELSE 0 END) AS failed_checks
        FROM monitoring.data_quality_check_results
        WHERE checked_at >= CURRENT_TIMESTAMP - INTERVAL '30 minutes';
        """
    )

    with engine.begin() as connection:
        row = connection.execute(query).mappings().first()

    return row


def insert_pipeline_health_summary(engine, summary):
    """
    Insert pipeline health summary.
    """

    total_checks = int(summary["total_checks"] or 0)
    passed_checks = int(summary["passed_checks"] or 0)
    warning_checks = int(summary["warning_checks"] or 0)
    failed_checks = int(summary["failed_checks"] or 0)

    if failed_checks > 0:
        pipeline_status = "FAIL"
    elif warning_checks > 0:
        pipeline_status = "WARN"
    elif total_checks == 0:
        pipeline_status = "WARN"
    else:
        pipeline_status = "PASS"

    query = text(
        """
        INSERT INTO monitoring.pipeline_health_summary (
            pipeline_name,
            total_checks,
            passed_checks,
            warning_checks,
            failed_checks,
            pipeline_status
        )
        VALUES (
            :pipeline_name,
            :total_checks,
            :passed_checks,
            :warning_checks,
            :failed_checks,
            :pipeline_status
        );
        """
    )

    with engine.begin() as connection:
        connection.execute(
            query,
            {
                "pipeline_name": "food_delivery_batch_pipeline",
                "total_checks": total_checks,
                "passed_checks": passed_checks,
                "warning_checks": warning_checks,
                "failed_checks": failed_checks,
                "pipeline_status": pipeline_status,
            },
        )

    print(
        "Pipeline health summary inserted: "
        f"status={pipeline_status}, "
        f"total={total_checks}, "
        f"passed={passed_checks}, "
        f"warnings={warning_checks}, "
        f"failed={failed_checks}"
    )


def insert_pipeline_level_alert_if_needed(engine, summary):
    """
    Insert pipeline-level alert if the overall health is not PASS.
    """

    total_checks = int(summary["total_checks"] or 0)
    warning_checks = int(summary["warning_checks"] or 0)
    failed_checks = int(summary["failed_checks"] or 0)

    if failed_checks > 0:
        severity = "HIGH"
        message = (
            f"Pipeline health is FAIL. "
            f"{failed_checks} checks failed out of {total_checks}."
        )
    elif warning_checks > 0 or total_checks == 0:
        severity = "MEDIUM"
        message = (
            f"Pipeline health is WARN. "
            f"{warning_checks} warnings found out of {total_checks} checks."
        )
    else:
        return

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
                "alert_name": "Pipeline health alert",
                "alert_category": "PIPELINE_HEALTH",
                "severity": severity,
                "message": message,
                "source_check_name": "pipeline_health_summary",
            },
        )

    print(f"Pipeline alert inserted: {message}")


def run_pipeline_monitoring_checks():
    """
    Create a pipeline-level health summary from recent check results.
    """

    print("Starting pipeline monitoring checks...")

    engine = create_postgres_engine()

    summary = get_latest_check_summary(engine)

    insert_pipeline_health_summary(engine, summary)
    insert_pipeline_level_alert_if_needed(engine, summary)

    print("Pipeline monitoring checks completed.")


if __name__ == "__main__":
    run_pipeline_monitoring_checks()