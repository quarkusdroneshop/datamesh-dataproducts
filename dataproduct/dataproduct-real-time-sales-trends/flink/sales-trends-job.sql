-- Real-time Sales Trends Flink Job
-- OrderEvents (${ORDER_EVENTS_TOPIC}) の FULFILLED 明細を Item 別にウィンドウ集計する。
--
-- 前提: order-events-job.sql が稼働しており、dataproduct-order-events トピックが存在すること。
-- schema/sales-trend.avsc を Apicurio に group=dataproducts, artifactId=sales-trends-value として登録すること。
-- Kafka sink (dataproduct-sales-trends-5m / dataproduct-sales-trends-daily) は
-- shop-cluster が auto.create.topics.enable: false のため、ジョブ投入前に
-- openshift/dataproducts/dataproduct-sales-trends-topic.yaml で明示的に作成しておく必要がある。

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
    orderSource     STRING,
    location        STRING,
    loyaltyMemberId STRING,
    orderStatus     STRING,
    lineItem        ROW<
        itemId STRING,
        item STRING,
        name STRING,
        price DECIMAL(10,2),
        lineItemStatus STRING,
        assemblyLine STRING
    >,
    sourceDomain    STRING,
    sourceTopic     STRING,
    WATERMARK FOR eventTimestamp AS eventTimestamp - INTERVAL '10' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = '${ORDER_EVENTS_TOPIC}',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'properties.group.id' = 'sales-trends-flink',
    -- 初回リリースだけ: 古いジョブがコミットした位置から続ける (earliest だと、全件を読み直して、集計の結果が、
    -- Kafka と Iceberg に、重複して入る)。docs/runbook-order-events-asite-first-release.md と同じ考え方。
    -- 次のリリースで earliest-offset に戻すかは、別に決める。位置が無いときだけ、earliest から読む。
    'scan.startup.mode' = 'group-offsets',
    'properties.auto.offset.reset' = 'earliest',
    -- データが疎らな(あるいは全く来ない)パーティションが1つでもあると、
    -- そのパーティションの watermark が進まず全体の event-time watermark が
    -- そこでブロックされ、TUMBLE ウィンドウが永久に close/emit されなくなる
    -- (ソース自体はレコードを正常に消費し続けるため気づきにくい)。
    -- 一定時間データが来ないパーティションは watermark 計算から除外する。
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

CREATE TABLE sales_trends_5m (
    item         STRING NOT NULL,
    windowStart  TIMESTAMP(3) NOT NULL,
    windowEnd    TIMESTAMP(3) NOT NULL,
    orderCount   BIGINT NOT NULL,
    revenue      DECIMAL(12,2) NOT NULL,
    assemblyLine STRING,
    location     STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'dataproduct-sales-trends-5m',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '${APICURIO_REGISTRY_URL}/apis/ccompat/v7',
    'value.avro-confluent.subject' = 'sales-trends-value',
    -- 登録済みのスキーマを指定する。指定しないと、Flink が作るスキーマの名前が違い、非互換で失敗する
    'value.avro-confluent.schema' = '{"type":"record","name":"SalesTrend","namespace":"io.quarkusdroneshop.dataproducts.salestrends","fields":[{"name":"item","type":"string"},{"name":"windowStart","type":{"type":"long","logicalType":"timestamp-millis"}},{"name":"windowEnd","type":{"type":"long","logicalType":"timestamp-millis"}},{"name":"orderCount","type":"long"},{"name":"revenue","type":{"type":"bytes","logicalType":"decimal","precision":12,"scale":2}},{"name":"assemblyLine","type":["null","string"],"default":null},{"name":"location","type":["null","string"],"default":null}]}'
);

CREATE TABLE sales_trends_daily (
    item         STRING NOT NULL,
    windowStart  TIMESTAMP(3) NOT NULL,
    windowEnd    TIMESTAMP(3) NOT NULL,
    orderCount   BIGINT NOT NULL,
    revenue      DECIMAL(12,2) NOT NULL,
    assemblyLine STRING,
    location     STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'dataproduct-sales-trends-daily',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '${APICURIO_REGISTRY_URL}/apis/ccompat/v7',
    'value.avro-confluent.subject' = 'sales-trends-value',
    -- 登録済みのスキーマを指定する。指定しないと、Flink が作るスキーマの名前が違い、非互換で失敗する
    'value.avro-confluent.schema' = '{"type":"record","name":"SalesTrend","namespace":"io.quarkusdroneshop.dataproducts.salestrends","fields":[{"name":"item","type":"string"},{"name":"windowStart","type":{"type":"long","logicalType":"timestamp-millis"}},{"name":"windowEnd","type":{"type":"long","logicalType":"timestamp-millis"}},{"name":"orderCount","type":"long"},{"name":"revenue","type":{"type":"bytes","logicalType":"decimal","precision":12,"scale":2}},{"name":"assemblyLine","type":["null","string"],"default":null},{"name":"location","type":["null","string"],"default":null}]}'
);

-- 5分 Tumbling Window
SET 'pipeline.name' = 'real-time-sales-trends/sales-trends-5m';
INSERT INTO sales_trends_5m
SELECT
    lineItem.item                          AS item,
    window_start                           AS windowStart,
    window_end                             AS windowEnd,
    COUNT(*)                               AS orderCount,
    CAST(COALESCE(SUM(lineItem.price), 0) AS DECIMAL(12,2)) AS revenue,
    lineItem.assemblyLine                  AS assemblyLine,
    location                               AS location
FROM TABLE(
    TUMBLE(TABLE order_events_src, DESCRIPTOR(eventTimestamp), INTERVAL '5' MINUTES)
)
WHERE eventType = 'LINE_ITEM_STATUS_CHANGED' AND orderStatus = 'FULFILLED'
GROUP BY window_start, window_end, lineItem.item, lineItem.assemblyLine, location;

-- 日次集計だが、デモ環境では1日分の待機が非現実的なため、ウィンドウ幅は
-- 5分に短縮している (テーブル名/フィールド名は "daily" のまま、実体は
-- 5分足の sales_trends_5m と同じ集計になる)。本番相当の日次集計へ戻す
-- 場合は INTERVAL '1' DAY に戻すこと。
SET 'pipeline.name' = 'real-time-sales-trends/sales-trends-daily';
INSERT INTO sales_trends_daily
SELECT
    lineItem.item                          AS item,
    window_start                           AS windowStart,
    window_end                             AS windowEnd,
    COUNT(*)                               AS orderCount,
    CAST(COALESCE(SUM(lineItem.price), 0) AS DECIMAL(12,2)) AS revenue,
    lineItem.assemblyLine                  AS assemblyLine,
    location                               AS location
FROM TABLE(
    TUMBLE(TABLE order_events_src, DESCRIPTOR(eventTimestamp), INTERVAL '5' MINUTES)
)
WHERE eventType = 'LINE_ITEM_STATUS_CHANGED' AND orderStatus = 'FULFILLED'
GROUP BY window_start, window_end, lineItem.item, lineItem.assemblyLine, location;

-- =========================================================
-- Iceberg (Lakekeeper REST Catalog) への書き込み。
-- 上の sales_trends_5m / sales_trends_daily (Kafka) と同じ計算結果を
-- Iceberg テーブル (iceberg/sales-trends-tables.sql で事前に
-- Trino から CREATE TABLE 済みであること) へも書き込み、Trino から
-- SQL でクエリ可能にする (trino/sales_trends_views.sql が参照する実体)。
-- 同じソーストピックを再度読むため別の consumer group
-- (sales-trends-flink-iceberg) を使う。
-- =========================================================

CREATE CATALOG iceberg_catalog WITH (
    'type' = 'iceberg',
    'catalog-type' = 'rest',
    'uri' = '${ICEBERG_REST_CATALOG_URL}',
    'warehouse' = 'dataproducts'
);

CREATE TABLE order_events_src_for_iceberg (
    eventId         STRING,
    orderId         STRING,
    eventType       STRING,
    eventTimestamp  TIMESTAMP(3),
    orderSource     STRING,
    location        STRING,
    loyaltyMemberId STRING,
    orderStatus     STRING,
    lineItem        ROW<
        itemId STRING,
        item STRING,
        name STRING,
        price DECIMAL(10,2),
        lineItemStatus STRING,
        assemblyLine STRING
    >,
    sourceDomain    STRING,
    sourceTopic     STRING,
    WATERMARK FOR eventTimestamp AS eventTimestamp - INTERVAL '10' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = '${ORDER_EVENTS_TOPIC}',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'properties.group.id' = 'sales-trends-flink-iceberg',
    -- 初回リリースだけ: 古いジョブがコミットした位置から続ける (earliest だと、全件を読み直して、集計の結果が、
    -- Kafka と Iceberg に、重複して入る)。docs/runbook-order-events-asite-first-release.md と同じ考え方。
    -- 次のリリースで earliest-offset に戻すかは、別に決める。位置が無いときだけ、earliest から読む。
    'scan.startup.mode' = 'group-offsets',
    'properties.auto.offset.reset' = 'earliest',
    -- データが疎らな(あるいは全く来ない)パーティションが1つでもあると、
    -- そのパーティションの watermark が進まず全体の event-time watermark が
    -- そこでブロックされ、TUMBLE ウィンドウが永久に close/emit されなくなる
    -- (ソース自体はレコードを正常に消費し続けるため気づきにくい)。
    -- 一定時間データが来ないパーティションは watermark 計算から除外する。
    'scan.watermark.idle-timeout' = '30s',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '${ORDER_EVENTS_REGISTRY_URL}/apis/ccompat/v7',
    'value.avro-confluent.subject' = 'order-events-value'
);

SET 'pipeline.name' = 'real-time-sales-trends/sales-trends-5m-to-iceberg';
INSERT INTO iceberg_catalog.dataproducts.sales_trends_5m
SELECT
    lineItem.item                              AS item,
    window_start,
    window_end,
    CAST(COUNT(*) AS BIGINT)                   AS order_count,
    CAST(COALESCE(SUM(lineItem.price), 0) AS DECIMAL(12,2)) AS revenue,
    lineItem.assemblyLine                      AS assembly_line,
    location
FROM TABLE(
    TUMBLE(TABLE order_events_src_for_iceberg, DESCRIPTOR(eventTimestamp), INTERVAL '5' MINUTES)
)
WHERE eventType = 'LINE_ITEM_STATUS_CHANGED' AND orderStatus = 'FULFILLED'
GROUP BY window_start, window_end, lineItem.item, lineItem.assemblyLine, location;

-- 上の sales_trends_daily (Kafka) と同じ理由でウィンドウ幅を5分に短縮している。
SET 'pipeline.name' = 'real-time-sales-trends/sales-trends-daily-to-iceberg';
INSERT INTO iceberg_catalog.dataproducts.sales_trends_daily
SELECT
    lineItem.item                              AS item,
    window_start,
    window_end,
    CAST(COUNT(*) AS BIGINT)                   AS order_count,
    CAST(COALESCE(SUM(lineItem.price), 0) AS DECIMAL(12,2)) AS revenue,
    lineItem.assemblyLine                      AS assembly_line,
    location
FROM TABLE(
    TUMBLE(TABLE order_events_src_for_iceberg, DESCRIPTOR(eventTimestamp), INTERVAL '5' MINUTES)
)
WHERE eventType = 'LINE_ITEM_STATUS_CHANGED' AND orderStatus = 'FULFILLED'
GROUP BY window_start, window_end, lineItem.item, lineItem.assemblyLine, location;
