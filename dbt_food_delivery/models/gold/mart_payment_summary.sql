SELECT
    payment_status,
    payment_method,
    payment_count,
    total_payment_amount,
    average_payment_amount,
    gold_processed_at
FROM {{ source('gold', 'payment_summary') }}