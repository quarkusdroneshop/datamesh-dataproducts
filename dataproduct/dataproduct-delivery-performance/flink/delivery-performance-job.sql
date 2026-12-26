-- Delivery Performance (納期遵守分析) Flink Job
-- 回答した納期 (注文の受付) と、良品が完了した時刻 (生産実績) の差を、明細ごとに出す。
-- 工程ごとの所要時間は、工程の進捗の開始と完了 (失敗) の差を足す。
-- 設計: quarkus-droneshop-demo-edge の doc/apps/delivery-analytics.md

SET 'execution.checkpointing.interval' = '10s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
-- 入力のトピックの保持期間 (7 日) に合わせる
SET 'table.exec.state.ttl' = '7 d';

CREATE TABLE order_events_src (
    eventId         STRING,
    orderId         STRING,
    eventType       STRING,
    lineItem        ROW<itemId STRING, item STRING>,
    promisedDueAt   BIGINT,
    deliveryOption  STRING,
    proc AS PROCTIME()
) WITH (
    'connector' = 'kafka',
    'topic' = '${ORDER_EVENTS_TOPIC}',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'properties.group.id' = 'delivery-performance-orders',
    'scan.startup.mode' = 'earliest-offset',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '${ORDER_EVENTS_REGISTRY_URL}/apis/ccompat/v7',
    'value.avro-confluent.subject' = 'order-events-value'
);

CREATE TABLE production_result_src (
    eventId         STRING,
    lineItemId      STRING,
    goodQty         INT,
    completedAt     TIMESTAMP(3),
    proc AS PROCTIME()
) WITH (
    'connector' = 'kafka',
    'topic' = 'dataproduct-production-result',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'properties.group.id' = 'delivery-performance-results',
    'scan.startup.mode' = 'earliest-offset',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '${APICURIO_REGISTRY_URL}/apis/ccompat/v7',
    'value.avro-confluent.subject' = 'dataproduct-production-result-value'
);

CREATE TABLE process_progress_src (
    eventId         STRING,
    lineItemId      STRING,
    process         STRING,
    phase           STRING,
    occurredAt      TIMESTAMP(3),
    simulated       BOOLEAN,
    proc AS PROCTIME()
) WITH (
    'connector' = 'kafka',
    'topic' = 'dataproduct-process-progress',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'properties.group.id' = 'delivery-performance-progress',
    'scan.startup.mode' = 'earliest-offset',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '${APICURIO_REGISTRY_URL}/apis/ccompat/v7',
    'value.avro-confluent.subject' = 'dataproduct-process-progress-value'
);

CREATE TABLE delivery_performance (
    lineItemId      STRING NOT NULL,
    orderId         STRING NOT NULL,
    item            STRING,
    deliveryOption  STRING,
    promisedDueAt   TIMESTAMP(3) NOT NULL,
    completedAt     TIMESTAMP(3) NOT NULL,
    delaySeconds    BIGINT NOT NULL,
    processSeconds  STRING,
    attempts        BIGINT NOT NULL,
    simulated       BOOLEAN NOT NULL,
    PRIMARY KEY (lineItemId) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'dataproduct-delivery-performance',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'key.format' = 'raw',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '${APICURIO_REGISTRY_URL}/apis/ccompat/v7',
    'value.avro-confluent.subject' = 'delivery-performance-value',
    -- 登録済みのスキーマを指定する。指定しないと、Flink が作るスキーマの名前が違い、非互換で失敗する
    'value.avro-confluent.schema' = '{"type":"record","name":"DeliveryPerformance","namespace":"io.quarkusdroneshop.dataproducts.deliveryperformance","fields":[{"name":"lineItemId","type":"string"},{"name":"orderId","type":"string"},{"name":"item","type":["null","string"],"default":null},{"name":"deliveryOption","type":["null","string"],"default":null},{"name":"promisedDueAt","type":{"type":"long","logicalType":"timestamp-millis"}},{"name":"completedAt","type":{"type":"long","logicalType":"timestamp-millis"}},{"name":"delaySeconds","type":"long"},{"name":"processSeconds","type":["null","string"],"default":null},{"name":"attempts","type":"long"},{"name":"simulated","type":"boolean"}]}'
);

-- 3 つの入力を同じ形にそろえる
CREATE TEMPORARY VIEW line_events AS
SELECT eventId, lineItem.itemId AS lineItemId, 'ORDER' AS kind, orderId, lineItem.item AS item, deliveryOption,
    promisedDueAt AS promisedMs, CAST(NULL AS TIMESTAMP(3)) AS at_time, CAST('' AS STRING) AS process,
    CAST(NULL AS STRING) AS phase, CAST(NULL AS INT) AS goodQty, FALSE AS simulated, proc
FROM order_events_src
WHERE eventType = 'ORDER_PLACED' AND lineItem.itemId IS NOT NULL
UNION ALL
SELECT eventId, lineItemId, 'RESULT', CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING),
    CAST(NULL AS BIGINT), completedAt, '', CAST(NULL AS STRING), goodQty, FALSE, proc
FROM production_result_src
UNION ALL
SELECT eventId, lineItemId, 'PROCESS', CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING),
    CAST(NULL AS BIGINT), occurredAt, process, phase, CAST(NULL AS INT), simulated, proc
FROM process_progress_src;

-- 同じ eventId は 1 回だけ数える (再送と読み直しへの備え)
CREATE TEMPORARY VIEW line_events_once AS
SELECT * FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY eventId ORDER BY proc ASC) AS rn FROM line_events
)
WHERE rn = 1;

CREATE TEMPORARY VIEW line_process AS
SELECT
    lineItemId,
    process,
    MAX(orderId)        AS orderId,
    MAX(item)           AS item,
    MAX(deliveryOption) AS deliveryOption,
    MAX(promisedMs)     AS promisedMs,
    MIN(at_time) FILTER (WHERE kind = 'RESULT' AND goodQty = 1) AS completedAt,
    COUNT(*) FILTER (WHERE kind = 'RESULT')                     AS attempts,
    MAX(CASE WHEN simulated THEN 1 ELSE 0 END)                  AS simulatedFlag,
    SUM(UNIX_TIMESTAMP(CAST(at_time AS STRING))) FILTER (WHERE phase IN ('COMPLETED', 'FAILED'))
        - SUM(UNIX_TIMESTAMP(CAST(at_time AS STRING))) FILTER (WHERE phase = 'STARTED') AS seconds
FROM line_events_once
GROUP BY lineItemId, process;

CREATE TEMPORARY VIEW delivery_performance_rows AS
SELECT
    lineItemId,
    MAX(orderId)                        AS orderId,
    MAX(item)                           AS item,
    MAX(deliveryOption)                 AS deliveryOption,
    CAST(TO_TIMESTAMP_LTZ(MAX(promisedMs), 3) AS TIMESTAMP(3)) AS promisedDueAt,
    MIN(completedAt)                    AS completedAt,
    TIMESTAMPDIFF(SECOND, CAST(TO_TIMESTAMP_LTZ(MAX(promisedMs), 3) AS TIMESTAMP(3)), MIN(completedAt)) AS delaySeconds,
    LISTAGG(CASE WHEN process <> '' THEN CONCAT(process, '=', CAST(seconds AS STRING)) END) AS processSeconds,
    SUM(attempts)                       AS attempts,
    MAX(simulatedFlag) = 1              AS simulated
FROM line_process
GROUP BY lineItemId
HAVING MAX(orderId) IS NOT NULL AND MAX(promisedMs) IS NOT NULL AND MIN(completedAt) IS NOT NULL;

SET 'pipeline.name' = 'delivery-performance/compute';
INSERT INTO delivery_performance
SELECT * FROM delivery_performance_rows;

-- =========================================================
-- Iceberg へは、公開トピックの変化を追記で残す (過去分の集計用)。
-- 最新の 1 行は、Trino の view で取る。
-- =========================================================
CREATE TABLE delivery_performance_changes (
    lineItemId      STRING,
    orderId         STRING,
    item            STRING,
    deliveryOption  STRING,
    promisedDueAt   TIMESTAMP(3),
    completedAt     TIMESTAMP(3),
    delaySeconds    BIGINT,
    processSeconds  STRING,
    attempts        BIGINT,
    simulated       BOOLEAN,
    updatedAt TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL
) WITH (
    'connector' = 'kafka',
    'topic' = 'dataproduct-delivery-performance',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'properties.group.id' = 'delivery-performance-iceberg',
    'scan.startup.mode' = 'earliest-offset',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '${APICURIO_REGISTRY_URL}/apis/ccompat/v7',
    'value.avro-confluent.subject' = 'delivery-performance-value'
);

CREATE CATALOG iceberg_catalog WITH (
    'type' = 'iceberg',
    'catalog-type' = 'rest',
    'uri' = '${ICEBERG_REST_CATALOG_URL}',
    'warehouse' = 'dataproducts'
);

SET 'pipeline.name' = 'delivery-performance/history-to-iceberg';
INSERT INTO iceberg_catalog.dataproducts.delivery_performance_history
SELECT
    lineItemId      AS line_item_id,
    orderId         AS order_id,
    item            AS item,
    deliveryOption  AS delivery_option,
    promisedDueAt   AS promised_due_at,
    completedAt     AS completed_at,
    delaySeconds    AS delay_seconds,
    processSeconds  AS process_seconds,
    attempts        AS attempts,
    simulated       AS simulated,
    CAST(updatedAt AS TIMESTAMP(3)) AS updated_at
FROM delivery_performance_changes;
