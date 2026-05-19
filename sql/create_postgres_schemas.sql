CREATE SCHEMA IF NOT EXISTS reference;
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS analytics;
CREATE SCHEMA IF NOT EXISTS monitoring;

CREATE TABLE IF NOT EXISTS monitoring.platform_setup_log (
    setup_id BIGSERIAL PRIMARY KEY,
    component_name TEXT NOT NULL,
    setup_status TEXT NOT NULL,
    setup_message TEXT,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO monitoring.platform_setup_log (
    component_name,
    setup_status,
    setup_message
)
VALUES (
    'postgres_schemas',
    'SUCCESS',
    'Initial PostgreSQL schemas created for food delivery platform.'
);
