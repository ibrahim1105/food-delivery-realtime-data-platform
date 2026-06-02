CREATE SCHEMA IF NOT EXISTS monitoring;

CREATE TABLE IF NOT EXISTS monitoring.data_quality_check_results (
    check_id SERIAL PRIMARY KEY,
    check_name VARCHAR(200) NOT NULL,
    check_category VARCHAR(100) NOT NULL,
    target_schema VARCHAR(100),
    target_table VARCHAR(100),
    target_column VARCHAR(100),
    status VARCHAR(20) NOT NULL,
    actual_value NUMERIC,
    expected_condition TEXT,
    message TEXT,
    checked_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS monitoring.pipeline_health_summary (
    summary_id SERIAL PRIMARY KEY,
    pipeline_name VARCHAR(200) NOT NULL,
    total_checks INTEGER NOT NULL,
    passed_checks INTEGER NOT NULL,
    warning_checks INTEGER NOT NULL,
    failed_checks INTEGER NOT NULL,
    pipeline_status VARCHAR(20) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS monitoring.pipeline_alerts (
    alert_id SERIAL PRIMARY KEY,
    alert_name VARCHAR(200) NOT NULL,
    alert_category VARCHAR(100) NOT NULL,
    severity VARCHAR(20) NOT NULL,
    status VARCHAR(20) DEFAULT 'OPEN',
    message TEXT NOT NULL,
    source_check_name VARCHAR(200),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    resolved_at TIMESTAMP
);