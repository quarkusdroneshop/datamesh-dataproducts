-- 全項目コピー: onb-src-e2e-test (C サイト) → dataproduct-onb-merge-e2e-test
-- 生成: Datamesh Console (topic_onboarding)。変換・マスキング・項目の絞り込みは、していない。キー (key) は引き継がない。
-- 元の読み始めは group-offsets (履歴の二重の取り込みを防ぐ。位置が無いときだけ earliest)。履歴も全部コピーしたいときは、人が変える。
SET 'execution.checkpointing.interval' = '10s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';

CREATE TABLE onb_merge_e2e_test_src (
    id STRING,
    qty INT
) WITH (
    'connector' = 'kafka',
    'topic' = 'onb-src-e2e-test',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'properties.group.id' = 'onb-merge-e2e-test-copy',
    'scan.startup.mode' = 'group-offsets',
    'properties.auto.offset.reset' = 'earliest',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '${APICURIO_REGISTRY_URL}/apis/ccompat/v6'
);

CREATE TABLE onb_merge_e2e_test_out (
    id STRING,
    qty INT
) WITH (
    'connector' = 'kafka',
    'topic' = 'dataproduct-onb-merge-e2e-test',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '${APICURIO_REGISTRY_URL}/apis/ccompat/v6',
    'value.avro-confluent.subject' = 'onb-merge-e2e-test-value',
    'sink.delivery-guarantee' = 'exactly-once',
    'sink.transactional-id-prefix' = 'onb-merge-e2e-test-copy-sink',
    'properties.transaction.timeout.ms' = '60000'
);

SET 'pipeline.name' = 'onb-merge-e2e-test/copy';
INSERT INTO onb_merge_e2e_test_out
SELECT
    id,
    qty
FROM onb_merge_e2e_test_src;
