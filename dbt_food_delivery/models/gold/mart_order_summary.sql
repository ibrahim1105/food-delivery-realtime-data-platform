SELECT
    total_orders,
    unique_customers,
    unique_restaurants,
    total_revenue,
    average_order_value,
    average_delivery_fee,
    average_discount_amount,
    gold_processed_at
FROM {{ source('gold', 'order_summary') }}