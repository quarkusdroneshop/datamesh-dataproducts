#!/bin/sh
# 入れ替えの準備 (flink_replace.py) が書いた SQL を、Flink の Session Cluster に投入する。
# ocpdeploy.sh の dataproducts_submit_flink_jobs の Pod と、同じ処理 (ジョブの jar を取り、envsubst して、sql-client)。
set -e
M=https://repo.maven.apache.org/maven2
M1=https://repo1.maven.org/maven2
curl -fL -o /opt/flink/lib/flink-sql-connector-kafka.jar $M/org/apache/flink/flink-sql-connector-kafka/3.2.0-1.19/flink-sql-connector-kafka-3.2.0-1.19.jar
curl -fL -o /opt/flink/lib/flink-sql-avro-confluent-registry.jar $M/org/apache/flink/flink-sql-avro-confluent-registry/1.19.1/flink-sql-avro-confluent-registry-1.19.1.jar
curl -fL -o /opt/flink/lib/iceberg-flink-runtime.jar $M1/org/apache/iceberg/iceberg-flink-runtime-1.19/1.10.2/iceberg-flink-runtime-1.19-1.10.2.jar
curl -fL -o /opt/flink/lib/iceberg-aws-bundle.jar $M1/org/apache/iceberg/iceberg-aws-bundle/1.10.2/iceberg-aws-bundle-1.10.2.jar
curl -fL -o /opt/flink/lib/hadoop-client-api.jar $M1/org/apache/hadoop/hadoop-client-api/3.3.6/hadoop-client-api-3.3.6.jar
curl -fL -o /opt/flink/lib/hadoop-client-runtime.jar $M1/org/apache/hadoop/hadoop-client-runtime/3.3.6/hadoop-client-runtime-3.3.6.jar
# asite の Registry URL。asite 自身では、自分の Registry を使う
: "${ORDER_EVENTS_REGISTRY_URL:=$APICURIO_REGISTRY_URL}"
: "${INVENTORY_EVENTS_REGISTRY_URL:=$APICURIO_REGISTRY_URL}"
export ORDER_EVENTS_REGISTRY_URL INVENTORY_EVENTS_REGISTRY_URL
# 秘密の値がないと、仮名が誰でも計算できる値になる。投入しない
if grep -q '\${PSEUDONYM_SECRET}' "${SQL_OUT:-/work/job.sql}" && [ -z "${PSEUDONYM_SECRET:-}" ]; then
  echo "PSEUDONYM_SECRET がありません (Secret dataproducts-pseudonym)" >&2; exit 1
fi
envsubst < "${SQL_OUT:-/work/job.sql}" > /tmp/job.sql
exec /opt/flink/bin/sql-client.sh -Dexecution.target=remote \
  -Drest.address="${FLINK_REST_HOST:-dataproducts-flink-rest}" -Drest.port=8081 -f /tmp/job.sql
