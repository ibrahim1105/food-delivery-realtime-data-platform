SELECT
    event_type,
    event_count,
    unique_customers,
    unique_sessions,
    gold_processed_at
FROM {{ source('gold', 'customer_funnel_summary') }}