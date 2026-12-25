-- Assembly Lead Time QDCA10pro Flink Job
-- order_events (OrderEvents) の LINE_ITEM_STATUS_CHANGED を itemId 単位に
-- MATCH_RECOGNIZE で PLACED → FULFILLED のリードタイムを算出する (QDCA10pro 版)。

-- Iceberg シンクはチェックポイント完了時にのみコミットする。セッションクラスタ側の
-- execution.checkpointing.interval は SQL クライアント投入ジョブには効かないため、
-- ジョブごとに明示する (orders-events-job.sql と同じ)。
SET 'execution.checkpointing.interval' = '10s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';

CREATE TABLE order_events_src (
    eventId         STRING,
    orderId         STRING,
    eventType       STRING,
    eventTimestamp  TIMESTAMP(3),
    orderStatus     STRING,
    lineItem        ROW<itemId STRING, item STRING, name STRING, price DECIMAL(10,2), lineItemStatus STRING, assemblyLine STRING>,
    WATERMARK FOR eventTimestamp AS eventTimestamp - INTERVAL '30' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = '${ORDER_EVENTS_TOPIC}',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'properties.group.id' = 'qdca10pro-lead-time-flink',
    -- 初回リリースだけ: 古いジョブがコミットした位置から続ける (earliest だと、全件を読み直して、集計の結果が、
    -- Kafka と Iceberg に、重複して入る)。docs/runbook-order-events-asite-first-release.md と同じ考え方。
    -- 次のリリースで earliest-offset に戻すかは、別に決める。位置が無いときだけ、earliest から読む。
    'scan.startup.mode' = 'group-offsets',
    'properties.auto.offset.reset' = 'earliest',
    'scan.watermark.idle-timeout' = '30s',
    'value.format' = 'avro-confluent',
    -- order-events は asite の Apicurio Registry でシリアライズされている。
    -- MirrorMaker2 はレコードのバイト列をそのままミラーするだけで
    -- schema-id は各サイトの Registry 間で共有されないため、デシリアライズには
    -- 実際にシリアライズした asite の Registry URL を使う必要がある
    -- (ミラー先サイト自身の Registry を使うと schema-id の意味が変わり壊れる)。
    'value.avro-confluent.url' = '${ORDER_EVENTS_REGISTRY_URL}/apis/ccompat/v7',
    'value.avro-confluent.subject' = 'order-events-value'
);

CREATE TABLE qdca10pro_lead_time (
    itemId          STRING NOT NULL,
    orderId         STRING NOT NULL,
    item            STRING,
    placedAt        TIMESTAMP(3) NOT NULL,
    fulfilledAt     TIMESTAMP(3) NOT NULL,
    leadTimeSeconds BIGINT NOT NULL,
    assemblyLine    STRING NOT NULL
) WITH (
    'connector' = 'kafka',
    'topic' = 'dataproduct-assembly-lead-time-qdca10pro',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '${APICURIO_REGISTRY_URL}/apis/ccompat/v7',
    'value.avro-confluent.subject' = 'qdca10pro-lead-time-value',
    -- 登録済みのスキーマを指定する。指定しないと、Flink が作るスキーマの名前が違い、非互換で失敗する
    'value.avro-confluent.schema' = '{"type":"record","name":"AssemblyLeadTime","namespace":"io.quarkusdroneshop.dataproducts.assemblyleadtime.qdca10pro","fields":[{"name":"itemId","type":"string"},{"name":"orderId","type":"string"},{"name":"item","type":["null","string"],"default":null},{"name":"placedAt","type":{"type":"long","logicalType":"timestamp-millis"}},{"name":"fulfilledAt","type":{"type":"long","logicalType":"timestamp-millis"}},{"name":"leadTimeSeconds","type":"long"},{"name":"assemblyLine","type":"string","default":"QDCA10PRO"}]}'
);

-- =========================================================
-- MATCH_RECOGNIZE の結果を 1 つのビューにまとめ、Kafka (公開トピック) と
-- Iceberg (Lakekeeper REST Catalog) の両方へ書き込む。
-- 同じ計算を 2 回走らせないよう STATEMENT SET で 1 ジョブにする。
-- Iceberg テーブルは iceberg/*.sql で事前に作成済み (列順は DDL と一致させる)。
-- Iceberg シンクはチェックポイント (execution.checkpointing.interval) ごとにコミットされる。
-- =========================================================
CREATE TEMPORARY VIEW qdca10pro_lead_time_matched AS
SELECT
    itemId,
    orderId,
    item,
    placedAt,
    fulfilledAt,
    TIMESTAMPDIFF(SECOND, placedAt, fulfilledAt) AS leadTimeSeconds,
    'QDCA10PRO' AS assemblyLine
-- MATCH_RECOGNIZE 内でのネストした ROW フィールド (lineItem.itemId 等) への
-- ドット参照は Calcite のパーサ/バリデータで解決に失敗することがあるため、
-- 事前にサブクエリでトップレベルの列へフラット化してから MATCH_RECOGNIZE する。
FROM (
    SELECT
        orderId,
        eventType,
        orderStatus,
        lineItem.itemId       AS liItemId,
        lineItem.item         AS liItem,
        lineItem.assemblyLine AS liAssemblyLine,
        eventTimestamp
    FROM order_events_src
)
    MATCH_RECOGNIZE (
        PARTITION BY liItemId
        ORDER BY eventTimestamp
        MEASURES
            P.liItemId AS itemId,
            P.orderId AS orderId,
            P.liItem AS item,
            P.eventTimestamp AS placedAt,
            F.eventTimestamp AS fulfilledAt
        AFTER MATCH SKIP PAST LAST ROW
        PATTERN (P I? F)
        -- 【2026-08-04 修正】qdca10-lead-time-job.sql と同じ理由で P の条件を修正
        -- (ORDER_PLACED イベントは eventType='ORDER_PLACED' で発行される)。
        DEFINE
            P AS P.eventType = 'ORDER_PLACED' AND P.orderStatus = 'PLACED' AND P.liAssemblyLine = 'QDCA10PRO',
            I AS I.eventType = 'LINE_ITEM_STATUS_CHANGED' AND I.orderStatus = 'IN_PROGRESS' AND I.liAssemblyLine = 'QDCA10PRO',
            F AS F.eventType = 'LINE_ITEM_STATUS_CHANGED' AND F.orderStatus = 'FULFILLED' AND F.liAssemblyLine = 'QDCA10PRO'
    );

CREATE CATALOG iceberg_catalog WITH (
    'type' = 'iceberg',
    'catalog-type' = 'rest',
    'uri' = '${ICEBERG_REST_CATALOG_URL}',
    'warehouse' = 'dataproducts'
);

SET 'pipeline.name' = 'assembly-lead-time-qdca10pro/lead-time';
EXECUTE STATEMENT SET
BEGIN
INSERT INTO qdca10pro_lead_time
SELECT itemId, orderId, item, placedAt, fulfilledAt, leadTimeSeconds, assemblyLine
FROM qdca10pro_lead_time_matched;

INSERT INTO iceberg_catalog.dataproducts.qdca10pro_lead_time
SELECT itemId, orderId, item, placedAt, fulfilledAt, leadTimeSeconds, assemblyLine
FROM qdca10pro_lead_time_matched;
END;
