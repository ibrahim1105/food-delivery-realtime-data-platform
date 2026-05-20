CREATE SCHEMA IF NOT EXISTS analytics;


CREATE TABLE IF NOT EXISTS analytics.rider_realtime_state (
    rider_id TEXT PRIMARY KEY,
    current_order_id TEXT,
    latest_delivery_status TEXT,
    latest_latitude NUMERIC(10, 6),
    latest_longitude NUMERIC(10, 6),
    latest_speed_kmph NUMERIC(10, 2),
    last_location_at TIMESTAMP,
    last_delivery_event_at TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);


CREATE TABLE IF NOT EXISTS analytics.rider_metrics (
    metric_name TEXT PRIMARY KEY,
    metric_value NUMERIC(18, 2) NOT NULL DEFAULT 0,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);


CREATE TABLE IF NOT EXISTS analytics.rider_delivery_summary (
    rider_id TEXT PRIMARY KEY,
    assigned_count INTEGER NOT NULL DEFAULT 0,
    picked_up_count INTEGER NOT NULL DEFAULT 0,
    on_the_way_count INTEGER NOT NULL DEFAULT 0,
    delivered_count INTEGER NOT NULL DEFAULT 0,
    delivery_failed_count INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);


INSERT INTO analytics.rider_metrics (
    metric_name,
    metric_value
)
VALUES
    ('rider_location_update_count', 0),
    ('unique_riders_seen', 0),
    ('rider_assigned_count', 0),
    ('rider_picked_up_count', 0),
    ('rider_on_the_way_count', 0),
    ('rider_delivered_count', 0),
    ('rider_delivery_failed_count', 0)
ON CONFLICT (metric_name)
DO NOTHING;