CREATE SCHEMA IF NOT EXISTS analytics;


CREATE TABLE IF NOT EXISTS analytics.customer_app_session_state (
    session_id TEXT PRIMARY KEY,
    customer_id TEXT,
    restaurant_id TEXT,
    menu_item_id TEXT,
    latest_event_type TEXT,
    first_event_at TIMESTAMP,
    latest_event_at TIMESTAMP,
    event_count INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);


CREATE TABLE IF NOT EXISTS analytics.customer_app_event_metrics (
    metric_name TEXT PRIMARY KEY,
    metric_value NUMERIC(18, 2) NOT NULL DEFAULT 0,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);


CREATE TABLE IF NOT EXISTS analytics.customer_funnel_metrics (
    metric_name TEXT PRIMARY KEY,
    metric_value NUMERIC(18, 2) NOT NULL DEFAULT 0,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);


INSERT INTO analytics.customer_app_event_metrics (
    metric_name,
    metric_value
)
VALUES
    ('app_open_count', 0),
    ('restaurant_view_count', 0),
    ('menu_item_view_count', 0),
    ('add_to_cart_count', 0),
    ('checkout_started_count', 0),
    ('order_placed_count', 0),
    ('cart_abandon_count', 0)
ON CONFLICT (metric_name)
DO NOTHING;


INSERT INTO analytics.customer_funnel_metrics (
    metric_name,
    metric_value
)
VALUES
    ('view_to_cart_rate', 0),
    ('cart_to_checkout_rate', 0),
    ('checkout_to_order_rate', 0),
    ('cart_abandon_rate', 0)
ON CONFLICT (metric_name)
DO NOTHING;