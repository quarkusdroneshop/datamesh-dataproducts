-- Drone Component Stock Flink Job
-- inventory-out (RestockRequestedEvent / RestockCompletedEvent) を skuId 単位に正規化し、
-- dataproduct-inventory-events トピックへ再公開する。

-- Iceberg シンクはチェックポイント完了時にのみコミットする。セッションクラスタ側の
-- execution.checkpointing.interval は SQL クライアント投入ジョブには効かないため、
-- ジョブごとに明示する (inventory-analytics-job.sql と同じ)。
SET 'execution.checkpointing.interval' = '10s';

CREATE TABLE inventory_out (
    skuId      STRING,
    item       STRING,
    eventType  STRING, -- RESTOCK_REQUESTED_EVENT / RESTOCK_COMPLETED_EVENT
    quantity   BIGINT, -- RestockCompletedEvent 発行時点の実在庫数 (inventory ドメイン側で更新)
    event_time TIMESTAMP(3) METADATA FROM 'timestamp',
    -- eventId を、入力の位置から決めるために使う (stock-events)。UUID() だと、再起動の読み直しのたびに
    -- 別の ID が付き、同じイベントが、重複として見分けられない (B サイトで、36 件が約 112 倍に増えた)。
    kafka_partition INT METADATA FROM 'partition' VIRTUAL,
    kafka_offset    BIGINT METADATA FROM 'offset' VIRTUAL,
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'inventory-out',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'properties.group.id' = 'component-stock-flink',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    -- inventory-out には過去、InventoryService の不具合により command.toString() (非JSON) が
    -- 混入していた (2026-07-21 修正済み)。過去分の不正レコードでジョブ全体がクラッシュし
    -- 続けないよう、パース失敗レコードは読み飛ばす。
    'json.ignore-parse-errors' = 'true'
);

CREATE TABLE component_stock_events (
    eventId        STRING NOT NULL,
    skuId          STRING NOT NULL,
    item           STRING NOT NULL,
    eventType      STRING NOT NULL,
    eventTimestamp TIMESTAMP(3) NOT NULL,
    sourceTopic    STRING NOT NULL
) WITH (
    'connector' = 'kafka',
    -- dataproduct.* 命名 (MirrorMaker2 のクロスサイト購読対象パターンに合致させるため)。
    -- 旧名は component_stock_events。
    'topic' = 'dataproduct-inventory-events',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'key.format' = 'raw',
    'key.fields' = 'skuId',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '${APICURIO_REGISTRY_URL}/apis/ccompat/v6',
    'value.avro-confluent.subject' = 'component-stock-events-value',
    -- 登録済みのスキーマ (component-stock-event.avsc) を指定する。指定しないと、Flink が作るスキーマの名前と型が違い、
    -- 非互換 (409) で失敗する。読む側も同じ (列挙型を、文字列の列で受ける)。列の NOT NULL も、スキーマと一致させる。
    'value.avro-confluent.schema' = '{"type":"record","name":"ComponentStockEvent","namespace":"io.quarkusdroneshop.dataproducts.componentstock","fields":[{"name":"eventId","type":"string"},{"name":"skuId","type":"string"},{"name":"item","type":"string"},{"name":"eventType","type":{"type":"enum","name":"ComponentStockEventType","symbols":["RESTOCK_REQUESTED","RESTOCK_COMPLETED"]}},{"name":"eventTimestamp","type":{"type":"long","logicalType":"timestamp-millis"}},{"name":"sourceTopic","type":"string"}]}'
);

SET 'pipeline.name' = 'inventory-event/stock-events';
INSERT INTO component_stock_events
SELECT
    -- 入力 (inventory-out) のパーティションとオフセットから決める。読み直しても、同じ ID になる。
    CONCAT('inventory-out-', CAST(i.kafka_partition AS STRING), '-', CAST(i.kafka_offset AS STRING)) AS eventId,
    i.skuId                                                      AS skuId,
    i.item                                                       AS item,
    CASE
        WHEN i.eventType = 'RESTOCK_REQUESTED_EVENT' THEN 'RESTOCK_REQUESTED'
        WHEN i.eventType = 'RESTOCK_COMPLETED_EVENT' THEN 'RESTOCK_COMPLETED'
        ELSE i.eventType
    END                                                           AS eventType,
    i.event_time                                                 AS eventTimestamp,
    'inventory-out'                                              AS sourceTopic
FROM inventory_out AS i
-- スキーマは null と、ほかの種類を受けない。欠けた行は、読み飛ばす
WHERE i.skuId IS NOT NULL AND i.item IS NOT NULL
  AND i.eventType IN ('RESTOCK_REQUESTED_EVENT', 'RESTOCK_COMPLETED_EVENT');

-- =========================================================
-- component_stock_current : skuId ごとの最新補充ステータス (upsert)
-- Iceberg 側は write.upsert.enabled=true, primary key = skuId
-- =========================================================

CREATE TABLE component_stock_current (
    skuId          STRING,
    item           STRING,
    latestStatus   STRING,
    lastEventAt    TIMESTAMP(3),
    PRIMARY KEY (skuId) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'component_stock_current',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'key.format' = 'raw',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '${APICURIO_REGISTRY_URL}/apis/ccompat/v6',
    'value.avro-confluent.subject' = 'component-stock-current-value'
);

SET 'pipeline.name' = 'inventory-event/stock-current';
INSERT INTO component_stock_current
SELECT
    skuId,
    item,
    CASE
        WHEN eventType = 'RESTOCK_REQUESTED_EVENT' THEN 'RESTOCK_REQUESTED'
        WHEN eventType = 'RESTOCK_COMPLETED_EVENT' THEN 'RESTOCK_COMPLETED'
        ELSE eventType
    END AS latestStatus,
    event_time AS lastEventAt
FROM inventory_out;

-- =========================================================
-- component_stock_quantity : item (ドローン品目) ごとの現在庫数 (upsert)
-- QDCA10/QDCA10pro など、同期的な Trino クエリではなくローカルキャッシュを
-- Kafka 経由で維持したい下流サービス向けの公開トピック。
-- skuId(ProductMaster の内部UUID)ではなく item をキーにしているのは、
-- QDCA10/QDCA10pro が skuId を一切知らず item コードだけで在庫を判断するため。
-- RESTOCK_COMPLETED_EVENT (実際に inStockQuantity が更新されたタイミング) のみを
-- 反映する (REQUESTED は数量が未確定のため対象外)。
-- =========================================================

CREATE TABLE component_stock_quantity (
    item              STRING NOT NULL,
    quantity          BIGINT NOT NULL,
    lastRestockedAt   TIMESTAMP(3) NOT NULL,
    PRIMARY KEY (item) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'dataproduct-component-stock-quantity',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'key.format' = 'raw',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '${APICURIO_REGISTRY_URL}/apis/ccompat/v6',
    'value.avro-confluent.subject' = 'component-stock-quantity-value',
    -- 登録するスキーマを指定する (schema/component-stock-quantity.avsc と同じ)。指定しないと、Flink が作るスキーマの
    -- レコード名が違い、Apicurio が非互換 (409) として拒否する。列の型と NOT NULL も、スキーマと一致させる。
    'value.avro-confluent.schema' = '{"type":"record","name":"ComponentStockQuantity","namespace":"io.quarkusdroneshop.dataproducts.componentstock","doc":"item (ドローン品目) ごとの現在庫数。RestockCompletedEvent (inventory ドメイン) 由来で、実際に補充が完了した時点の数量のみを反映する。QDCA10/QDCA10pro など下流サービスがローカルキャッシュを構築するための公開トピック。","fields":[{"name":"item","type":"string","doc":"QDC_A101 等の品目コード"},{"name":"quantity","type":"long"},{"name":"lastRestockedAt","type":{"type":"long","logicalType":"timestamp-millis"}}]}'
);

SET 'pipeline.name' = 'component-stock-quantity-from-restock';
INSERT INTO component_stock_quantity
SELECT
    item,
    quantity,
    event_time AS lastRestockedAt
FROM inventory_out
WHERE eventType = 'RESTOCK_COMPLETED_EVENT';

-- =========================================================
-- component_stock_quantity への注文消費反映 (QDCA10/QDCA10pro)
-- 【2026-07-21 追加】これまで component_stock_quantity は補充完了時点の数量
-- しか反映しておらず、注文による消費が一切反映されないため、この dataproduct を
-- 参照する下流 (在庫管理ページ等) では常に「補充時の数値のまま」に見えていた。
-- QDCA10/QDCA10pro は在庫判定用にローカルで保持している消費後の絶対数を
-- component-stock-decrement (JSON) へ publish するので、それをそのまま
-- upsert する (上と同じ sink キー=item のため、後着イベントが優先される)。
-- =========================================================

CREATE TABLE component_stock_decrement (
    item       STRING,
    quantity   BIGINT,
    event_time TIMESTAMP(3) METADATA FROM 'timestamp',
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'dataproduct-component-stock-decrement',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'properties.group.id' = 'component-stock-flink',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

SET 'pipeline.name' = 'component-stock-quantity-from-order-decrement';
INSERT INTO component_stock_quantity
SELECT
    item,
    quantity,
    event_time AS lastRestockedAt
FROM component_stock_decrement;

-- =========================================================
-- Iceberg (Lakekeeper REST Catalog) への書き込み。
-- iceberg/component-stock-tables.sql で Trino から事前に CREATE TABLE 済みの
--   - component_stock_events  : 正規化済みイベントの append-only 履歴
--   - component_stock_current : skuId ごとの最新補充ステータス (upsert)
-- へ書き込む。上の Kafka 向けジョブとは別 consumer group (*-iceberg) で読み、
-- 両 INSERT を 1 つの STATEMENT SET (1 ジョブ) にまとめる。
-- =========================================================

CREATE CATALOG iceberg_catalog WITH (
    'type' = 'iceberg',
    'catalog-type' = 'rest',
    'uri' = '${ICEBERG_REST_CATALOG_URL}',
    'warehouse' = 'dataproducts'
);

-- Kafka 側 component_stock_events と同じ eventId (UUID) を Iceberg にも残すため、
-- inventory_out を再正規化せず、上で公開した dataproduct-inventory-events を読む。
CREATE TABLE component_stock_events_src_for_iceberg (
    eventId        STRING NOT NULL,
    skuId          STRING NOT NULL,
    item           STRING NOT NULL,
    eventType      STRING NOT NULL,
    eventTimestamp TIMESTAMP(3) NOT NULL,
    sourceTopic    STRING NOT NULL
) WITH (
    'connector' = 'kafka',
    'topic' = 'dataproduct-inventory-events',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'properties.group.id' = 'component-stock-flink-iceberg-events',
    'scan.startup.mode' = 'earliest-offset',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '${APICURIO_REGISTRY_URL}/apis/ccompat/v6',
    'value.avro-confluent.subject' = 'component-stock-events-value',
    -- 登録済みのスキーマ (component-stock-event.avsc) を指定する。指定しないと、Flink が作るスキーマの名前と型が違い、
    -- 非互換 (409) で失敗する。読む側も同じ (列挙型を、文字列の列で受ける)。列の NOT NULL も、スキーマと一致させる。
    'value.avro-confluent.schema' = '{"type":"record","name":"ComponentStockEvent","namespace":"io.quarkusdroneshop.dataproducts.componentstock","fields":[{"name":"eventId","type":"string"},{"name":"skuId","type":"string"},{"name":"item","type":"string"},{"name":"eventType","type":{"type":"enum","name":"ComponentStockEventType","symbols":["RESTOCK_REQUESTED","RESTOCK_COMPLETED"]}},{"name":"eventTimestamp","type":{"type":"long","logicalType":"timestamp-millis"}},{"name":"sourceTopic","type":"string"}]}'
);

CREATE TABLE inventory_out_for_iceberg (
    skuId      STRING,
    item       STRING,
    eventType  STRING,
    quantity   BIGINT,
    event_time TIMESTAMP(3) METADATA FROM 'timestamp'
) WITH (
    'connector' = 'kafka',
    'topic' = 'inventory-out',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'properties.group.id' = 'component-stock-flink-iceberg-current',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

-- component_stock_current は Trino で作成した素の Iceberg テーブルで identifier field
-- を持たないため、PRIMARY KEY 付きの Flink テーブルとして開いて upsert する。
CREATE TABLE component_stock_current_sink (
    sku_id         STRING,
    item           STRING,
    latest_status  STRING,
    last_event_at  TIMESTAMP(6),
    PRIMARY KEY (sku_id) NOT ENFORCED
) WITH (
    'connector' = 'iceberg',
    'catalog-name' = 'iceberg_catalog',
    'catalog-type' = 'rest',
    'uri' = '${ICEBERG_REST_CATALOG_URL}',
    'warehouse' = 'dataproducts',
    'catalog-database' = 'dataproducts',
    'catalog-table' = 'component_stock_current',
    'upsert-enabled' = 'true'
);

SET 'pipeline.name' = 'component-stock-to-iceberg';
BEGIN STATEMENT SET;

-- 履歴 (append-only)。再デプロイで earliest から読み直すと重複するため、
-- 再デプロイ前に TRUNCATE すること。
INSERT INTO iceberg_catalog.dataproducts.component_stock_events
SELECT
    eventId        AS event_id,
    skuId          AS sku_id,
    item,
    eventType      AS event_type,
    eventTimestamp AS event_timestamp,
    sourceTopic    AS source_topic
FROM component_stock_events_src_for_iceberg;

-- skuId ごとの最新補充ステータス。Kafka 側 component_stock_current と同じ変換
-- (パース失敗行は skuId が NULL になるため除外)。
INSERT INTO component_stock_current_sink
SELECT
    skuId                                  AS sku_id,
    LAST_VALUE(item)                       AS item,
    LAST_VALUE(
        CASE
            WHEN eventType = 'RESTOCK_REQUESTED_EVENT' THEN 'RESTOCK_REQUESTED'
            WHEN eventType = 'RESTOCK_COMPLETED_EVENT' THEN 'RESTOCK_COMPLETED'
            ELSE eventType
        END)                               AS latest_status,
    CAST(MAX(event_time) AS TIMESTAMP(6))  AS last_event_at
FROM inventory_out_for_iceberg
WHERE skuId IS NOT NULL
GROUP BY skuId;

END;
