SELECT
    rider_id,
    assigned_count,
    picked_up_count,
    on_the_way_count,
    delivered_count,
    delivery_failed_count,
    unique_orders_handled,
    gold_processed_at
FROM {{ source('gold', 'rider_performance_summary') }}