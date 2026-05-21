CREATE SCHEMA IF NOT EXISTS analytics;


DROP VIEW IF EXISTS analytics.vw_executive_summary;
DROP VIEW IF EXISTS analytics.vw_order_operations;
DROP VIEW IF EXISTS analytics.vw_customer_funnel_summary;
DROP VIEW IF EXISTS analytics.vw_rider_operations_summary;
DROP VIEW IF EXISTS analytics.vw_latest_order_states;
DROP VIEW IF EXISTS analytics.vw_latest_customer_sessions;
DROP VIEW IF EXISTS analytics.vw_latest_rider_states;
DROP VIEW IF EXISTS analytics.vw_top_riders_by_deliveries;
DROP VIEW IF EXISTS analytics.vw_realtime_alerts;


CREATE VIEW analytics.vw_executive_summary AS
SELECT
    COALESCE(MAX(CASE WHEN metric_name = 'total_orders_created' THEN metric_value END), 0) AS total_orders,
    COALESCE(MAX(CASE WHEN metric_name = 'total_revenue_created' THEN metric_value END), 0) AS total_revenue,
    COALESCE(MAX(CASE WHEN metric_name = 'delivered_count' THEN metric_value END), 0) AS delivered_orders,
    COALESCE(MAX(CASE WHEN metric_name = 'payment_failed_count' THEN metric_value END), 0) AS payment_failures,
    COALESCE((
        SELECT MAX(metric_value)
        FROM analytics.customer_app_event_metrics
        WHERE metric_name = 'cart_abandon_count'
    ), 0) AS cart_abandons,
    COALESCE((
        SELECT MAX(metric_value)
        FROM analytics.rider_metrics
        WHERE metric_name = 'unique_riders_seen'
    ), 0) AS unique_riders_seen,
    CURRENT_TIMESTAMP AS refreshed_at
FROM analytics.live_order_metrics;


CREATE VIEW analytics.vw_order_operations AS
SELECT
    metric_name,
    metric_value,
    updated_at
FROM analytics.live_order_metrics
WHERE metric_name IN (
    'total_orders_created',
    'total_revenue_created',
    'payment_success_count',
    'payment_failed_count',
    'restaurant_accepted_count',
    'restaurant_rejected_count',
    'rider_assigned_count',
    'picked_up_count',
    'on_the_way_count',
    'delivered_count',
    'delivery_failed_count'
)
ORDER BY metric_name;


CREATE VIEW analytics.vw_customer_funnel_summary AS
SELECT
    'event_count' AS metric_category,
    metric_name,
    metric_value,
    updated_at
FROM analytics.customer_app_event_metrics

UNION ALL

SELECT
    'conversion_rate' AS metric_category,
    metric_name,
    metric_value,
    updated_at
FROM analytics.customer_funnel_metrics;


CREATE VIEW analytics.vw_rider_operations_summary AS
SELECT
    metric_name,
    metric_value,
    updated_at
FROM analytics.rider_metrics
ORDER BY metric_name;


CREATE VIEW analytics.vw_latest_order_states AS
SELECT
    order_id,
    customer_id,
    restaurant_id,
    rider_id,
    order_total,
    payment_method,
    payment_status,
    restaurant_decision,
    latest_delivery_status,
    created_at,
    payment_at,
    restaurant_at,
    rider_assigned_at,
    picked_up_at,
    on_the_way_at,
    delivered_at,
    delivery_failed_at,
    updated_at
FROM analytics.order_lifecycle_state
ORDER BY updated_at DESC;


CREATE VIEW analytics.vw_latest_customer_sessions AS
SELECT
    session_id,
    customer_id,
    restaurant_id,
    menu_item_id,
    latest_event_type,
    first_event_at,
    latest_event_at,
    event_count,
    updated_at
FROM analytics.customer_app_session_state
ORDER BY updated_at DESC;


CREATE VIEW analytics.vw_latest_rider_states AS
SELECT
    rider_id,
    current_order_id,
    latest_delivery_status,
    latest_latitude,
    latest_longitude,
    latest_speed_kmph,
    last_location_at,
    last_delivery_event_at,
    updated_at
FROM analytics.rider_realtime_state
ORDER BY updated_at DESC;


CREATE VIEW analytics.vw_top_riders_by_deliveries AS
SELECT
    rider_id,
    assigned_count,
    picked_up_count,
    on_the_way_count,
    delivered_count,
    delivery_failed_count,
    updated_at
FROM analytics.rider_delivery_summary
ORDER BY delivered_count DESC, updated_at DESC;


CREATE VIEW analytics.vw_realtime_alerts AS
SELECT
    alert_id,
    alert_type,
    severity,
    order_id,
    alert_message,
    created_at,
    is_resolved
FROM monitoring.realtime_alerts
ORDER BY created_at DESC;