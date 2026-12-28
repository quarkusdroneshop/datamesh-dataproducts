# Data Products

QuarkusDroneShop におけるドメイン間のイベント処理・データアクセスを、既存サービス間の直接連携(生 Kafka トピックの相互購読)から **データプロダクト経由**に切り替えるための基盤である。

## 方針

- **ドメインをまたぐデータ連携は、必ずここに定義するデータプロダクト経由とする。** ドメインサービス(inventory / qdca10 / qdca10pro / homeoffice / web / counter 等)が他ドメインのトピックや DB を直接購読・参照することは禁止とする。
- データプロダクトは **Kafka を中心**に据える。ドメインの生イベントを取り込み、加工した結果を Kafka トピック(および Iceberg テーブル)として再公開する。
- スキーマは **Apicurio Service Registry** で一元管理し、互換性モード `BACKWARD` (可能な範囲で `BACKWARD_TRANSITIVE`) を強制する。ドメインサービス内部の独自シリアライザ(例: `OrderRecordDeserializer` 等)はそのままでよいが、データプロダクトの境界を越えるスキーマは Apicurio 登録の Avro スキーマに統一する。
- 採用技術:
  - **Apache Flink** — Stream Processing。ドメインの生イベントを正規化・集計・join してデータプロダクトを生成する。
  - **Apache Iceberg** — Table Format。Flink の出力を Iceberg テーブルとして永続化し、Time travel・監査・バッチ/ストリーム両対応のストレージとする。
  - **Trino** — SQL Query Engine。他ドメイン・BI・RHDH・AI Agent からのデータアクセスはすべて Trino 経由(`dataproducts.*` スキーマの公開ビューのみ)とする。ドメイン内部の Iceberg テーブルは直接公開しない。

### dataproduct 経由に統一すべきケース / しなくてよいケース

「ドメインをまたぐ連携は dataproduct 経由に統一する」方針は、**同じ情報が既に governed な dataproduct として存在するのに、それを無視して別の直接トピックでも同じ情報をやり取りしているケース**を対象とする。すべての Kafka トピックを dataproduct でラップし直すという意味ではない。

- **dataproduct 経由に統一すべき例: `qdca10-in` / `qdca10pro-in`(counter → QDCA10/QDCA10pro)**
  以前は counter が新規注文を QDCA10/QDCA10pro に伝える際、`qdca10-in`/`qdca10pro-in` という 1 対 1 のポイントツーポイント通知トピックへ直接発行していた。しかし QDCA10/QDCA10pro は本番では既に [OrderEvents](dataproduct/dataproduct-order-events/README.md) (`dataproduct-order-events` の `ORDER_PLACED`) を購読するよう移行済みであり、`qdca10-in`/`qdca10pro-in` は**本番では誰も読んでいない冗長経路**になっていた。counter の送信先を `orders-in`(dataproduct-order-events の入力元と共通)に統一し、`qdca10-in`/`qdca10pro-in` への直接発行コード自体を削除した(2026-07-22)。

- **同様に統一した例: Homeoffice (Real-Time Order Board)**
  homeoffice も従来は counter が直接発行する `shop-asite.orders-in`(注文全体をまとめた JSON)を購読していた。これも OrderEvents 経由(`dataproduct-order-events` の `ORDER_PLACED`、明細単位)に統一した。dataproduct 側は明細単位でストリームされ「この注文の明細はこれで全部」という区切りが無いため、homeoffice 側に `OrderAssemblyAggregator`(orderId ごとにオンメモリ集約し、一定時間 (debounce) 新しい明細が届かなくなった注文を確定として扱う)を新設して吸収している。

- **dataproduct 経由にしない例(意図的な例外): `orders-in`(Web/counter → counter 自身)**
  counter 自身が購読している `orders-in`(Web 等が発行する生の注文コマンド)は dataproduct 化しない。理由は次の 2 点:
  1. **`orders-in` は `dataproduct-order-events` の入力元(ソース)そのもの。** OrderEvents Flink ジョブ自身がこの `orders-in` を読んで `dataproduct-order-events` を生成しており、これを dataproduct 経由に置き換えようとすると「dataproduct を作るために `orders-in` を読む処理」と「counter が `orders-in` を読む処理」を両方持つだけで意味がない。
  2. **counter は注文の正本(system of record)を持つサービスである。** `onOrderInTx()` で `Order` を永続化し Debezium Outbox イベントを発火する起点そのものであり、ここを Flink ジョブ経由にすると、注文作成という最もクリティカルな経路に Flink ジョブ停止・MirrorMaker2 の設定ドリフト・スロット枯渇といった障害点を新たに持ち込むことになる(実際、このリポジトリではいずれも過去に発生している)。データの一次発生源を、その正当な所有者・最初の消費者が直接読むのは、データメッシュの考え方としても妥当である。

**判断基準のまとめ:** 「同じ内容を提供する governed な dataproduct が既に存在するか」「自分がそのデータの一次所有者/生成者か、それとも単なる下流消費者か」の 2 点で判断する。下流消費者であり、かつ dataproduct が既に存在するなら dataproduct 経由に統一する。自分がデータの一次所有者(正本を作る側)であれば、生トピックを直接読んでよい。

### 命名・テーブル規約

各データプロダクトは、次の 2 系統の Iceberg テーブルを持つことを基本とする。

- `<product>_current` — 最新状態(upsert)
- `<product>_history` — 変更履歴(append-only)

### ディレクトリ構成

```
dataproduct/
  dataproduct-<name>/
    schema/    Apicurio 登録用 Avro スキーマ
    flink/     Flink Job (SQL / DataStream)
    iceberg/   Iceberg テーブル DDL
    trino/     Trino 公開ビュー定義
    deploy/    KafkaTopic・Flink ジョブの定義 (gen_deploy.py が生成)
    README.md  プロダクト個別の設計・ソース・SLA
sites/<asite|bsite|csite>/<name>/   サイトごとの値 (トピック名など)。ArgoCD Application が見る
release/     gen_deploy.py (配備物の生成)・リリース用スクリプト・onboarding (Topic のデータプロダクト化のリリース)
pipeline/    Tekton: リリースの品質ゲート・オンボーディングの検査
tests/       静的な検査 (tests/README.md)
platform/    サイトの基盤 (serverless: OpenShift Serverless / Knative。未適用)
docs/        ArgoCD リリースの設計・各サイトの初回リリースの手順書
kafka-connect/  Debezium 用 Kafka Connect のイメージ
```

## データプロダクト一覧

| データプロダクト | サイト | 概要 | 主なソース(既存トピック) |
|---|---|---|---|
| [OrderEvents](dataproduct/dataproduct-order-events/README.md) | A | 全ドメイン共通の正規化済み注文イベント。他プロダクトの土台となるハブ | `orders-in`, `orders-up`(qdca10 / qdca10pro / counter) |
| [Real-time Sales Trends](dataproduct/dataproduct-real-time-sales-trends/README.md) | C | 売上のリアルタイム集計(5分・日次) | OrderEvents |
| [Dataproduct Inventory Event](dataproduct/dataproduct-inventory-event/README.md) | B | 部品補充の現在ステータス・履歴 | `inventory-in`, `inventory-out`, `inventory-live` |
| [Inventory Analytics](dataproduct/dataproduct-inventory-analytics/README.md) | B | 在庫消費速度・欠品リスク分析 | Dataproduct Inventory Event, OrderEvents |
| [Assembly Order Work](dataproduct/dataproduct-assembly-order-work/README.md) | B | Counter が QDCA10 / QDCA10pro に依頼した組立業務を、在庫と束ねた明細ごとの現在状態 | OrderEvents, Inventory |
| [Assembly Line QDCA10](dataproduct/dataproduct-assembly-line-qdca10/README.md) / [QDCA10pro](dataproduct/dataproduct-assembly-line-qdca10pro/README.md) | B | 組立工程の結果 (旧名: Assembly Result) | OrderEvents(qdca10 / qdca10pro 由来) |
| [Assembly Lead Time QDCA10](dataproduct/dataproduct-assembly-lead-time-qdca10/README.md) / [QDCA10pro](dataproduct/dataproduct-assembly-lead-time-qdca10pro/README.md) | C | 組立工程のリードタイム | OrderEvents(`LINE_ITEM_STATUS_CHANGED`) |
| [Customer 360](dataproduct/dataproduct-customer-360/README.md) | B | 顧客プロファイルの統合ビュー | `loyalty-updates`, `rewards`, Postgres CDC(`postgresql-prod.dronedb.public.customers`), OrderEvents |

サイトは、プロダクトを Flink で動かし、出力トピックを持つサイト (A / B / C)。他のサイトへは MirrorMaker2 が `shop-bsite.<topic>` のような名前で複製する。

依存関係: OrderEvents(ハブ) → Real-time Sales Trends / Assembly Order Work / Assembly Line / Assembly Lead Time / Customer 360。Dataproduct Inventory Event(独立) → Inventory Analytics(+ OrderEvents) / Assembly Order Work。

### アプリが直接発行するデータプロダクト

生産管理と工場の方式で使います。アプリがトピック `dataproduct-<名前>` に直接書き、Flink ジョブはありません。

| データプロダクト | 発行するアプリ | 内容 |
|---|---|---|
| [Parts Catalog](dataproduct/dataproduct-parts-catalog/README.md) | production-control | 部品と組み合わせの条件 |
| [Parts Stock](dataproduct/dataproduct-parts-stock/README.md) | inventory | オプション部品の在庫 |
| [Delivery Estimate](dataproduct/dataproduct-delivery-estimate/README.md) | production-control | 納期の見込み |
| [Production Plan](dataproduct/dataproduct-production-plan/README.md) | production-control | 指図ごとの生産計画 |
| [Production Result](dataproduct/dataproduct-production-result/README.md) | production-control | 指図ごとの生産実績 |
| [Process Progress](dataproduct/dataproduct-process-progress/README.md) | factory | 工程の開始・完了・失敗 |
| [Equipment Status](dataproduct/dataproduct-equipment-status/README.md) | factory | 設備の状態 |
| [Warehouse Stock](dataproduct/dataproduct-warehouse-stock/README.md) | factory | 倉庫の棚ごとの在庫 |

新しい Topic のデータプロダクト化は、Developer Hub → Datamesh Console の承認 → ブランチ `dataproduct/<名前>` の検査 → ArgoCD の Sync の順で進める (`datamesh-console/README.md`、`docs/onboarding-release-design.md`)。

## ガバナンス・カタログ連携

- 各データプロダクトのスキーマ・オーナー・SLA・品質ルールは OpenMetadata(`openmetadata-export`)に登録し、RHDH の `rhdh-plugin-data-catalog` から検索可能にする。
- 新規トピック作成は `datamesh-ai-agent-platform/frontend/developer-hub-plugin` (Developer Hub の「Kafka トピック作成依頼」) の申請フローを経由し、ドメイン間で無断にトピックを作成しない。
- スキーマ変更承認は将来的に `datamesh-ai-agent-platform/agent/governance-agent` と連携させる想定。

## 認証・認可

- **認証は Keycloak(RHBK, 既存の共通コンポーネント)に一元化する。** Flink / Apicurio / Trino それぞれに個別の資格情報を作らず、Keycloak にサービスアカウントクライアント(`dataproducts-flink`, `dataproducts-registry`, `trino-coordinator` 等)を作成し、OIDC / Client Credentials で認証する。具体的な realm・client-id・secret・接続先URLは環境ごとに異なるため、実装時にコードへ埋め込まず `oc create secret` で都度注入する。
- **認可(誰がどのデータを見られるか)は Trino 側のアクセス制御で行う。** Keycloak は「誰であるか」を確定させるだけで、行/カラムマスキングのような認可判断はできないため、Trino の File-based System Access Control(`quarkusdroneshop-ansible/openshift/dataproducts/trino-access-control-rules.json`)でスキーマ・テーブル・カラム単位の権限とマスキングルールを定義する。将来的にルールが複雑化した場合は OPA(`access-control.name=OPA`)への切り替えを想定し、`datamesh-ai-agent-platform` のガードレール(OPA + Keycloak)と方式を揃える。
- Customer 360 の PII カラム(氏名・メール)は、`dataproducts-consumer` グループには自動マスキング、`dataproducts-customer360-full` グループ(CRM等)のみ非マスキングとなるようルール分離している。

## 運用の補足 (2026-12-27〜28)

- 原則の巡回は、1 日 1 回の CronJob です。
- 検査を通った変更の自動リリースで、古い ConfigMap が残ってタイムアウトする不具合を直しました。
- `assembly-order-work` の `workStatus` と `stockStatus` は文字列です。`inventory-analytics` の stockout-risk は、登録済みの Avro スキーマで出力します。
- `order-tracking` と `delivery-performance` の契約の案は `metadata/contracts` にあります。

## デプロイ手順

基盤 (Flink Kubernetes Operator・Trino・Lakekeeper・Debezium) は `quarkusdroneshop-ansible/script/ocpdeploy.sh dataproducts <サブコマンド>` で、サイトごとに入れる。

```
# 1. Flink Operator + Trino (Helm)。事前に Keycloak へ trino-coordinator クライアントを作成し、
#    Secret trino-oidc (KEYCLOAK_ISSUER_URL / TRINO_OIDC_CLIENT_ID / TRINO_OIDC_CLIENT_SECRET) を作成しておく
./script/ocpdeploy.sh dataproducts setup
./script/ocpdeploy.sh dataproducts lakekeeper    # Iceberg REST Catalog
./script/ocpdeploy.sh dataproducts debezium      # inventory Outbox 用 (B サイト)
```

プロダクト (スキーマの登録・Flink ジョブの入れ替え) は、**ArgoCD の Application `datamesh-<name>`** (サイト × プロダクト、手動 Sync) でリリースする。`sites/<site>/<name>` を見て、wave 1 でスキーマを登録 (互換性の違反は Sync を止める)、wave 2 で同名の古いジョブを止めて投入する。手順と品質ゲートは [docs/argocd-release.md](docs/argocd-release.md)、サイトの初回は `docs/runbook-*.md`。配備物は `python3 release/gen_deploy.py <name> --sites <site>` で生成し、手で直さない。

`ocpdeploy.sh dataproducts schemas` / `deploy` は、ArgoCD 移行前の経路としてスクリプトに残っているが、リリースの正規の経路は ArgoCD である。

関連ファイル: [flink-operator.yaml](../quarkusdroneshop-ansible/openshift/flink-operator.yaml), [flink-session-cluster.yaml](../quarkusdroneshop-ansible/openshift/dataproducts/flink-session-cluster.yaml), [trino-values.yaml](../quarkusdroneshop-ansible/openshift/dataproducts/trino-values.yaml), [trino-access-control-rules.json](../quarkusdroneshop-ansible/openshift/dataproducts/trino-access-control-rules.json)。
