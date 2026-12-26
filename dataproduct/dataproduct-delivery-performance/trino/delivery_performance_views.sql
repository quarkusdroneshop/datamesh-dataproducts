CREATE SCHEMA IF NOT EXISTS dataproducts.delivery_performance;

-- 明細ごとの最新の 1 行
CREATE OR REPLACE VIEW dataproducts.delivery_performance.lines AS
WITH ranked AS (
    SELECT
        line_item_id, order_id, item, delivery_option, promised_due_at, completed_at,
        delay_seconds, process_seconds, attempts, simulated,
        ROW_NUMBER() OVER (PARTITION BY line_item_id ORDER BY updated_at DESC) AS rn
    FROM iceberg.dataproducts.delivery_performance_history
)
SELECT
    line_item_id, order_id, item, delivery_option, promised_due_at, completed_at,
    delay_seconds, process_seconds, attempts, simulated
FROM ranked
WHERE rn = 1;
