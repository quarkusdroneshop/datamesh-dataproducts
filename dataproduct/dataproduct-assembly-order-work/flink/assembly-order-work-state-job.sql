-- Assembly Order Work: 状態 (dataproduct-assembly-order-work) のジョブ
-- 明細 (itemId) ごとの状態を、Inventory の在庫と束ね、会員ID・価格・注文の合計金額・明細数も付けて、upsert で出力する。
-- 振り分け (dataproduct-assembly-dispatch) は、別のジョブ (assembly-order-work-job.sql)。
--
-- 上書き (upsert, キー itemId) なので、先頭から読み直しても、同じ結果になる (だから earliest でよい)。
-- グループ ID は、振り分けのジョブと分ける (オフセットの確定が、お互いを動かさないように)。
--
-- 注: 現状の生トピックに「組立中」を示すイベントは無い (orders-up 到達 = 完了)。
-- そのため workStatus は REQUESTED → FULFILLED / OUT_OF_STOCK の遷移になり、IN_PROGRESS は将来用 (現状は出力されない)。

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
    'properties.group.id' = 'assembly-order-work-state-flink',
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
    'properties.group.id' = 'assembly-order-work-state-flink',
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
    'properties.group.id' = 'assembly-order-work-state-flink',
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
    'value.avro-confluent.url' = '${APICURIO_REGISTRY_URL}/apis/ccompat/v7',
    'value.avro-confluent.subject' = 'component-stock-quantity-value'
);

-- =========================================================
-- シンク
-- =========================================================
CREATE TABLE assembly_order_work (
    itemId        STRING NOT NULL,
    orderId       STRING NOT NULL,
    item          STRING NOT NULL,
    assemblyLine  STRING,
    workStatus    STRING NOT NULL,
    stockQuantity BIGINT,
    stockStatus   STRING NOT NULL,
    requestedAt   TIMESTAMP(3) NOT NULL,
    updatedAt     TIMESTAMP(3) NOT NULL,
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
    'value.avro-confluent.url' = '${APICURIO_REGISTRY_URL}/apis/ccompat/v7',
    'value.avro-confluent.subject' = 'assembly-order-work-value',
    'value.avro-confluent.schema' = '{"type":"record","name":"AssemblyOrderWork","namespace":"io.quarkusdroneshop.dataproducts.assemblyorderwork","doc":"組立業務 (明細 = itemId) ごとの現在状態。Counter が QDCA10 / QDCA10pro に依頼した組立を OrderEvents から受け、Inventory の在庫 (component-stock-quantity) と束ねて 1 本の状態として公開する。","fields":[{"name":"itemId","type":"string","doc":"明細ID (キー)"},{"name":"orderId","type":"string"},{"name":"item","type":"string","doc":"QDC_A101 等の品目コード"},{"name":"assemblyLine","type":["null","string"],"default":null,"doc":"QDCA10 / QDCA10PRO"},{"name":"workStatus","type":"string","doc":"REQUESTED / IN_PROGRESS / FULFILLED / OUT_OF_STOCK"},{"name":"stockQuantity","type":["null","long"],"default":null,"doc":"品目の最新在庫数 (未観測は null)"},{"name":"stockStatus","type":"string","doc":"IN_STOCK / LOW / OUT / UNKNOWN"},{"name":"requestedAt","type":{"type":"long","logicalType":"timestamp-millis"}},{"name":"updatedAt","type":{"type":"long","logicalType":"timestamp-millis"}},{"name":"loyaltyMemberId","type":["null","string"],"default":null,"doc":"会員ID (メールアドレス)。会員でない注文は null"},{"name":"price","type":["null",{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}],"default":null,"doc":"この明細の価格"},{"name":"orderTotal","type":["null",{"type":"bytes","logicalType":"decimal","precision":12,"scale":2}],"default":null,"doc":"注文全体の合計金額 (明細の価格の合計)"},{"name":"orderItemCount","type":["null","long"],"default":null,"doc":"注文に含まれる明細の数 (すべて FULFILLED かどうかの判定に使う)"}]}'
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

SET 'pipeline.name' = 'assembly-order-work/state';
BEGIN STATEMENT SET;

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
    CASE WHEN w.loyaltyMemberId IS NULL OR w.loyaltyMemberId = '' THEN w.loyaltyMemberId ELSE CONCAT('anon-', SUBSTRING(SHA256(CONCAT('${PSEUDONYM_SECRET}', LOWER(w.loyaltyMemberId))), 1, 16)) END,
    w.price,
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
