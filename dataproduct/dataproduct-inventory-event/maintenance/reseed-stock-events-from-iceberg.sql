-- 一度きり: 重複を除いた 36 件を、Iceberg から dataproduct-inventory-events (B) に、書き戻す。
-- 背景: docs/runbook-inventory-event-bsite-first-release.md の手順 6 (トピックの作り直し)。
--   元の表: iceberg.dataproducts.component_stock_events_dedup (Trino で作成。36 行、event_id は元の ID)。
-- ArgoCD の管理外 (flink/ に置かない)。ジョブは、Iceberg を読み終えると、FINISHED になる。
-- 実行は 1 回だけ。2 回流すと、36 件が、重複して書かれる (eventId が同じなので、Iceberg 側では、見分けられるが、
--   トピックには、重複が残る)。
-- 変数: ${KAFKA_BOOTSTRAP_URLS} ${APICURIO_REGISTRY_URL} ${ICEBERG_REST_CATALOG_URL} (envsubst)。

SET 'pipeline.name' = 'inventory-event/reseed-stock-events';

CREATE CATALOG iceberg_catalog WITH (
    'type' = 'iceberg',
    'catalog-type' = 'rest',
    'uri' = '${ICEBERG_REST_CATALOG_URL}',
    'warehouse' = 'dataproducts'
);

-- component-stock-job.sql の component_stock_events と、同じ定義 (トピック・キー・Avro のサブジェクト)。
CREATE TABLE component_stock_events (
    eventId        STRING,
    skuId          STRING,
    item           STRING,
    eventType      STRING,
    eventTimestamp TIMESTAMP(3),
    sourceTopic    STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'dataproduct-inventory-events',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'key.format' = 'raw',
    'key.fields' = 'skuId',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '${APICURIO_REGISTRY_URL}/apis/ccompat/v7',
    'value.avro-confluent.subject' = 'component-stock-events-value'
);

INSERT INTO component_stock_events
SELECT
    event_id        AS eventId,
    sku_id          AS skuId,
    item,
    event_type      AS eventType,
    event_timestamp AS eventTimestamp,
    source_topic    AS sourceTopic
FROM iceberg_catalog.dataproducts.component_stock_events_dedup;
