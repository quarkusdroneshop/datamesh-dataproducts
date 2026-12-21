-- Assembly Order Work Flink Job
-- Counter (orders-in) と QDCA10 / QDCA10pro (組立) の間に入り、
--   1. 組立依頼を一度受け、組立ライン宛ての明細に振り分けて
--      dataproduct-assembly-dispatch (OrderEvent 互換 Avro, ORDER_PLACED) へ出力する
--      → QDCA10 / QDCA10pro はこのトピックを購読する (デシリアライザは従来のまま)
--   2. 明細 (itemId) ごとの状態を Inventory の在庫と束ね、会員ID・価格・注文の合計金額・明細数も付けて
--      dataproduct-assembly-order-work (upsert) へ出力する
--
-- 配置先: bsite (QDCA / inventory-event と同サイト)。
--   orders-in は MirrorMaker2 でミラーされた shop-asite.orders-in、
--   orders-up / eighty-six / component-stock-quantity は bsite ローカル。
--   ( ./script/ocpdeploy.sh dataproducts deploy --site bsite assembly-order-work )
-- 欠品でも dispatch は止めない (欠品は従来通り QDCA の eighty-six で検知)。
-- 在庫は状態トピックに併記するだけ。
--
-- 注: 現状の生トピックに「組立中」を示すイベントは無い (orders-up 到達 = 完了)。
-- そのため workStatus は REQUESTED → FULFILLED / OUT_OF_STOCK の遷移になり、
-- IN_PROGRESS は将来用 (現状は出力されない)。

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
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

CREATE TABLE orders_up (
    orderId    STRING,
    lineItemId STRING,
    item       STRING,
    name       STRING,
    madeBy     STRING,
    event_time TIMESTAMP(3) METADATA FROM 'timestamp'
) WITH (
    'connector' = 'kafka',
    'topic' = '${ORDERS_UP_TOPIC}',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'properties.group.id' = 'assembly-order-work-flink',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

CREATE TABLE eighty_six (
    orderId    STRING,
    lineItemId STRING,
    item       STRING,
    event_time TIMESTAMP(3) METADATA FROM 'timestamp'
) WITH (
    'connector' = 'kafka',
    'topic' = '${EIGHTY_SIX_TOPIC}',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'properties.group.id' = 'assembly-order-work-flink',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

-- 品目ごとの最新在庫 (changelog として扱うため upsert-kafka)
CREATE TABLE component_stock_quantity_src (
    item            STRING,
    quantity        BIGINT,
    lastRestockedAt TIMESTAMP(3),
    PRIMARY KEY (item) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'dataproduct-component-stock-quantity',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'key.format' = 'raw',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '${APICURIO_REGISTRY_URL}/apis/ccompat/v6',
    'value.avro-confluent.subject' = 'component-stock-quantity-value'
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

CREATE TABLE assembly_order_work (
    itemId        STRING,
    orderId       STRING,
    item          STRING,
    assemblyLine  STRING,
    workStatus    STRING,
    stockQuantity BIGINT,
    stockStatus   STRING,
    requestedAt   TIMESTAMP(3),
    updatedAt     TIMESTAMP(3),
    loyaltyMemberId STRING,
    price           DECIMAL(10,2),
    orderTotal      DECIMAL(12,2),
    orderItemCount  BIGINT,
    PRIMARY KEY (itemId) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'dataproduct-assembly-order-work',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'key.format' = 'raw',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '${APICURIO_REGISTRY_URL}/apis/ccompat/v6',
    'value.avro-confluent.subject' = 'assembly-order-work-value'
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

-- 注文ごとの合計金額と明細数 (reward などが、この 1 本だけで判定できるようにする)。
CREATE TEMPORARY VIEW order_totals AS
SELECT orderId, SUM(price) AS orderTotal, COUNT(*) AS orderItemCount
FROM work_requests WHERE itemId IS NOT NULL
GROUP BY orderId;

SET 'pipeline.name' = 'assembly-order-work/dispatch-and-work';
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
    loyaltyMemberId,
    'PLACED',
    ROW(itemId, item, name, price, 'PLACED', assemblyLine, CAST(NULL AS STRING)),
    'assembly-order-work',
    'orders-in'
FROM work_requests
WHERE itemId IS NOT NULL;

-- 2. 状態: 依頼 / 完了 / 欠品を明細ごとに畳み込み、在庫を結合
--   rank: 1=REQUESTED 3=FULFILLED 4=OUT_OF_STOCK (到着順が前後しても最大を採用)
INSERT INTO assembly_order_work
SELECT
    w.itemId, w.orderId, w.item, w.assemblyLine,
    CASE w.maxRank WHEN 4 THEN 'OUT_OF_STOCK' WHEN 3 THEN 'FULFILLED' ELSE 'REQUESTED' END,
    s.quantity,
    CASE WHEN s.quantity IS NULL THEN 'UNKNOWN'
         WHEN s.quantity <= 0 THEN 'OUT'
         WHEN s.quantity < 5 THEN 'LOW'
         ELSE 'IN_STOCK' END,
    w.requestedAt, w.updatedAt,
    w.loyaltyMemberId, w.price,
    CAST(t.orderTotal AS DECIMAL(12,2)), t.orderItemCount
FROM (
    SELECT
        itemId,
        MAX(orderId)      AS orderId,
        MAX(item)         AS item,
        MAX(assemblyLine) AS assemblyLine,
        MAX(rnk)          AS maxRank,
        MIN(CASE WHEN rnk = 1 THEN ts END) AS requestedAt,
        MAX(ts)           AS updatedAt,
        MAX(loyaltyMemberId) AS loyaltyMemberId,   -- 依頼の行にだけ値がある (完了・欠品の行は NULL)
        MAX(price)        AS price
    FROM (
        SELECT itemId, orderId, item, assemblyLine, 1 AS rnk, event_time AS ts,
               loyaltyMemberId, price
        FROM work_requests WHERE itemId IS NOT NULL
        UNION ALL
        SELECT lineItemId, orderId, item,
               CASE WHEN madeBy LIKE 'qdca10pro%' THEN 'QDCA10PRO'
                    WHEN madeBy LIKE 'qdca10%' THEN 'QDCA10'
                    ELSE CAST(NULL AS STRING) END,
               3, event_time, CAST(NULL AS STRING), CAST(NULL AS DECIMAL(10,2))
        FROM orders_up WHERE lineItemId IS NOT NULL AND orderId IS NOT NULL
        UNION ALL
        SELECT lineItemId, orderId, item, CAST(NULL AS STRING), 4, event_time,
               CAST(NULL AS STRING), CAST(NULL AS DECIMAL(10,2))
        FROM eighty_six WHERE lineItemId IS NOT NULL AND orderId IS NOT NULL
    )
    GROUP BY itemId
) AS w
LEFT JOIN component_stock_quantity_src AS s ON s.item = w.item
LEFT JOIN order_totals AS t ON t.orderId = w.orderId;

END;
