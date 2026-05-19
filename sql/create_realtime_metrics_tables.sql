CREATE SCHEMA IF NOT EXISTS analytics;
CREATE SCHEMA IF NOT EXISTS monitoring;


CREATE TABLE IF NOT EXISTS analytics.order_lifecycle_state (
    order_id TEXT PRIMARY KEY,
    customer_id TEXT,
    restaurant_id TEXT,
    rider_id TEXT,
    order_total NUMERIC(12, 2),
    payment_method TEXT,
    payment_status TEXT,
    restaurant_decision TEXT,
    latest_delivery_status TEXT,
    created_at TIMESTAMP,
    payment_at TIMESTAMP,
    restaurant_at TIMESTAMP,
    rider_assigned_at TIMESTAMP,
    picked_up_at TIMESTAMP,
    on_the_way_at TIMESTAMP,
    delivered_at TIMESTAMP,
    delivery_failed_at TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);


CREATE TABLE IF NOT EXISTS analytics.live_order_metrics (
    metric_name TEXT PRIMARY KEY,
    metric_value NUMERIC(18, 2) NOT NULL DEFAULT 0,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);


CREATE TABLE IF NOT EXISTS monitoring.realtime_alerts (
    alert_id BIGSERIAL PRIMARY KEY,
    alert_type TEXT NOT NULL,
    severity TEXT NOT NULL,
    order_id TEXT,
    alert_message TEXT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    is_resolved BOOLEAN NOT NULL DEFAULT FALSE
);


INSERT INTO analytics.live_order_metrics (metric_name, metric_value)
VALUES
    ('total_orders_created', 0),
    ('total_revenue_created', 0),
    ('payment_success_count', 0),
    ('payment_failed_count', 0),
    ('restaurant_accepted_count', 0),
    ('restaurant_rejected_count', 0),
    ('rider_assigned_count', 0),
    ('picked_up_count', 0),
    ('on_the_way_count', 0),
    ('delivered_count', 0),
    ('delivery_failed_count', 0)
ON CONFLICT (metric_name)
DO NOTHING;