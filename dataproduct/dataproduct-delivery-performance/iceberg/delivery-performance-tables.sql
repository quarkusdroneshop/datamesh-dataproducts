CREATE SCHEMA IF NOT EXISTS iceberg.dataproducts;

CREATE TABLE IF NOT EXISTS iceberg.dataproducts.delivery_performance_history (
    line_item_id     VARCHAR,
    order_id         VARCHAR,
    item             VARCHAR,
    delivery_option  VARCHAR,
    promised_due_at  TIMESTAMP(3),
    completed_at     TIMESTAMP(3),
    delay_seconds    BIGINT,
    process_seconds  VARCHAR,
    attempts         BIGINT,
    simulated        BOOLEAN,
    updated_at       TIMESTAMP(3)
)
WITH (
    format = 'PARQUET',
    partitioning = ARRAY['day(completed_at)']
);
