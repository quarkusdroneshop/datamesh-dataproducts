-- Assembly Order Work: 振り分け (dispatch) のジョブ
-- Counter (orders-in) の組立依頼を受け、組立ライン宛ての明細に展開して
-- dataproduct-assembly-dispatch (OrderEvent 互換 Avro, ORDER_PLACED) へ出力する。QDCA10 / QDCA10pro が購読する。
-- 状態の公開 (dataproduct-assembly-order-work) は、別のジョブ (assembly-order-work-state-job.sql)。
--
-- 配置先: bsite。orders-in は MirrorMaker2 でミラーされた shop-asite.orders-in。
--   ( ./script/ocpdeploy.sh dataproducts deploy --site bsite assembly-order-work )
-- 欠品でも dispatch は止めない (欠品は従来通り QDCA の eighty-six で検知)。
--
-- ⚠ 開始位置は group-offsets (前回の続きから)。earliest にすると、過去の注文がすべて ORDER_PLACED として
--   QDCA に流れ直し、組立が二重になる。このジョブを入れ替えるときは、古いジョブを取り消してから投入すること。
--   (グループ assembly-order-work-flink に確定したオフセットが無いときだけ、auto.offset.reset=earliest で先頭から読む)

-- 会員番号とお客様の名前は仮名にする (order-events と同じ計算。秘密の値は全サイトで同じ)。
SET 'execution.checkpointing.interval' = '10s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';

-- =========================================================
-- ソース
-- =========================================================
CREATE TABLE orders_in (
    id                 STRING,
    orderSource        STRING,
    location           STRING,
    loyaltyMemberId    STRING,
    qdca10LineItems    ARRAY<ROW<itemId STRING, item STRING, name STRING, price DECIMAL(10,2)>>,
    qdca10proLineItems ARRAY<ROW<itemId STRING, item STRING, name STRING, price DECIMAL(10,2)>>,
    event_time         TIMESTAMP(3) METADATA FROM 'timestamp'
) WITH (
    'connector' = 'kafka',
    'topic' = '${ORDERS_IN_TOPIC}',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'properties.group.id' = 'assembly-order-work-flink',
    'scan.startup.mode' = 'group-offsets',
    'properties.auto.offset.reset' = 'earliest',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

-- =========================================================
-- シンク
-- =========================================================
-- dispatch: dataproduct-order-events (OrderEvent) と同じ形の ORDER_PLACED。
-- QDCA の OrderEventOrderInDeserializer が eventType / lineItem.assemblyLine を見る。
CREATE TABLE assembly_dispatch (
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
        assemblyLine STRING,
        madeBy STRING
    >,
    sourceDomain    STRING,
    sourceTopic     STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'dataproduct-assembly-dispatch',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'key.format' = 'raw',
    'key.fields' = 'orderId',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '${APICURIO_REGISTRY_URL}/apis/ccompat/v6',
    'value.avro-confluent.subject' = 'assembly-dispatch-value',
    'sink.delivery-guarantee' = 'exactly-once',
    'sink.transactional-id-prefix' = 'assembly-dispatch-sink-v1',
    'properties.transaction.timeout.ms' = '60000'
);

-- 組立依頼 (orders-in の明細を組立ラインごとに展開) をビューにして再利用する。
CREATE TEMPORARY VIEW work_requests AS
SELECT o.id AS orderId, o.orderSource, o.location, o.loyaltyMemberId, o.event_time,
       t.itemId, t.item, t.name, t.price, 'QDCA10' AS assemblyLine
FROM orders_in AS o CROSS JOIN UNNEST(o.qdca10LineItems) AS t(itemId, item, name, price)
UNION ALL
SELECT o.id, o.orderSource, o.location, o.loyaltyMemberId, o.event_time,
       t.itemId, t.item, t.name, t.price, 'QDCA10PRO'
FROM orders_in AS o CROSS JOIN UNNEST(o.qdca10proLineItems) AS t(itemId, item, name, price);

SET 'pipeline.name' = 'assembly-order-work/dispatch';
BEGIN STATEMENT SET;

-- 1. 振り分け: 依頼を組立ラインごとに ORDER_PLACED として出力 (QDCA 向け)
INSERT INTO assembly_dispatch
SELECT
    MD5(CONCAT(orderId, '|', itemId, '|ORDER_PLACED|', CAST(event_time AS STRING))),
    orderId,
    'ORDER_PLACED',
    event_time,
    orderSource,
    location,
    CASE WHEN loyaltyMemberId IS NULL OR loyaltyMemberId = '' THEN loyaltyMemberId ELSE CONCAT('anon-', SUBSTRING(SHA256(CONCAT('${PSEUDONYM_SECRET}', LOWER(loyaltyMemberId))), 1, 16)) END,
    'PLACED',
    ROW(itemId, item, CASE WHEN name IS NULL OR name = '' THEN name ELSE CONCAT('anon-', SUBSTRING(SHA256(CONCAT('${PSEUDONYM_SECRET}', name)), 1, 16)) END, price, 'PLACED', assemblyLine, CAST(NULL AS STRING)),
    'assembly-order-work',
    'orders-in'
FROM work_requests
WHERE itemId IS NOT NULL;

END;
