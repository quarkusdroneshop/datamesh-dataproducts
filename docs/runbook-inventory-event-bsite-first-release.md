# 手順書: B サイト inventory-event の重複の除去と、初回リリース (ArgoCD)

状態: **手順書だけ。何も実行していない。** 各手順は、実行の前に、人の承認が要る。
対象: B サイト (`quarkusdroneshop-demo`)、プロダクト `dataproduct-inventory-event`。
関連: `runbook-order-events-asite-first-release.md` (A サイトの同種の手順)、`argocd-release.md`。

## 0. 調査の結果 (2026-12-21、読み取りだけ)

| 項目 | 結果 |
|---|---|
| Iceberg `component_stock_events` | 4,047 行 / 異なる `event_id` 4,047 (重複なしに見える) |
| **中身で数えると** (`sku_id, item, event_type, event_timestamp`) | **36 件の本当のイベント**。同じ内容が、73 回 (9 件)・82 回 (6 件)・138 回 (21 件) ずつ入っている |
| 原因 | `component-stock-job.sql` の `UUID() AS eventId` (53 行目)。Flink が、書くたびに、新しい ID を付ける。`stock-events` ジョブは、チェックポイントがなく、再起動のたびに、`inventory-out` を最初から読み直し、同じイベントを、別の ID で、書き直した (B の JobManager は 105 回再起動) |
| 期間 | 12/08 08:57 〜 12/14 01:29 (UTC)。それ以降、新しいイベントはない |
| `inventory-out` | 先頭 = 末尾 = 36 (**全部、保持期間 7 日で、消えている**)。今は、読み直しても、何も出ない。新しい重複は、積まれていない |
| `dataproduct-inventory-events` | 先頭 0、末尾 4,047 (重複を含む)。保持期間 7 日 (消えるのは、これから) |
| 4 本のジョブ | `stock-events`、`stock-current`、`quantity-from-restock`、`quantity-from-order-decrement` は、チェックポイントなし (12/13 より前の SQL で投入されたまま) |
| A サイトの order-events | 影響なし。`eventId` は、ソースの内容から決める形 (SQL にコメントあり) |

**影響**
- `component_stock_events` を読む集計は、約 100 倍 (4,047 ÷ 36) に膨らんでいる。
- 読む側: `dataproduct-inventory-analytics` (`stockout_risk`、`inventory_turnover` など。`dataproduct-inventory-events` を読む)、Trino のビュー (`component_stock_views.sql`)。
- `component_stock_current` (キーで上書き) と、`quantity-*` (upsert) は、最後の値でそろうので、影響は小さい。

## 1. 方針

1. **本当のイベント (36 件) は、残す。** `inventory-out` の元データは、すでに消えている。Iceberg の 4,047 行が、唯一の記録。
2. Iceberg は、**中身で重複を除いて**、36 行にする。
3. SQL の `UUID()` を、**入力の位置 (パーティションとオフセット) から決まる ID**に変える。読み直しても、同じ ID になり、重複を見つけられて、冪等になる。
4. 4 本のジョブにチェックポイントを付ける (最新の SQL で、入れ替える)。
5. 初回リリース (ArgoCD) は、重複の除去のあとに行う。

## 2. 事前の確認 (変更なし)

| # | 確認 | 方法 | 合格の条件 |
|---|---|---|---|
| 1 | 36 件の内訳を控える | `SELECT sku_id, item, event_type, event_timestamp, count(*) FROM iceberg.dataproducts.component_stock_events GROUP BY 1,2,3,4 ORDER BY 4` の結果を、作業用に保存 | 36 行 |
| 2 | 下流を調べる | `dataproduct-inventory-analytics` の表 (`stockout_risk`、`inventory_turnover`) の行数と、値 | 重複の影響を受けている (記録して、あとで、比べる) |
| 3 | Trino に書き込む権限 | A と同じ (`CREATE TABLE` → `DROP TABLE`)。B の Trino の ID は `86c76ed2-…` | 作れて、消せる |
| 4 | 古いジョブの一覧 | B の Flink の画面で、4 本と、ほかの 2 本 (Iceberg 書き込み) の、SQL と開始時刻 | 一覧を保存 |
| 5 | B の ArgoCD (`openshift-gitops`) | Application、`dp-common` の有無 | (まだ無い見込み) |
| 6 | DH / B の DiskPressure、実行中の Run | `oc get nodes` / `oc get pipelinerun` | False / 0 本 |

## 3. SQL を直す (リポジトリの変更。クラスターには、影響なし)

対象: `dataproduct/dataproduct-inventory-event/flink/component-stock-job.sql`

1. `inventory_out` の表に、Kafka のメタデータ列を足す:
   ```sql
   `kafka_partition` INT METADATA FROM 'partition' VIRTUAL,
   `kafka_offset`    BIGINT METADATA FROM 'offset' VIRTUAL
   ```
2. `stock-events` の `UUID() AS eventId` を、次に変える:
   ```sql
   CONCAT('inventory-out-', CAST(i.kafka_partition AS STRING), '-', CAST(i.kafka_offset AS STRING)) AS eventId
   ```
3. 検査 (`check_dataproducts.py`) と、テストを通す。表の列が、Avro・Iceberg・Trino と、合っているか (検査 D、H、I) を確認する。
4. コミットして、push する (push は、人が行う)。
- 注意: Iceberg の `event_id` の形が、UUID から、`inventory-out-<p>-<o>` に変わる。下流が、`event_id` の形を、決め打ちしていないか、確認する。
- 注意: `inventory-out` は、今は空なので、新しい ID の効果は、**次にイベントが来たときから**。

## 4. 古いジョブを止める (実行の日)

1. B の `stock-events` (`insert-into_…component_stock_events`) を止める。**これが、重複の原因。** セーブポイントは、不要 (状態がない)。
2. 続けて、`stock-current`、`quantity-from-restock`、`quantity-from-order-decrement`、Iceberg 書き込みの 2 本 (`component-stock-events-to-iceberg`、`component-stock-current-to-iceberg`) も、止める。
   - 名前が、リポジトリの SQL と違うため、`flink_replace.py` では止められない。Flink の画面か、REST の `PATCH /jobs/<id>?mode=cancel` で、手で止める。
3. `RUNNING` が、このプロダクトについて 0 本になったことを確認する。

## 5. Iceberg の重複を消す (Trino)

**前提:** 手順 4 で、書き込むジョブが、止まっている。

1. 控え: 行数 4,047、本当のイベント 36 (手順 2 の #1)。
2. 中身で、1 行にした、新しい表を作る:
   ```sql
   CREATE TABLE iceberg.dataproducts.component_stock_events_dedup
   WITH (format = 'PARQUET', partitioning = ARRAY['day(event_timestamp)'])
   AS SELECT min(event_id) AS event_id, sku_id, item, event_type, event_timestamp, min(source_topic) AS source_topic
      FROM iceberg.dataproducts.component_stock_events
      GROUP BY sku_id, item, event_type, event_timestamp;
   ```
3. 検証: 36 行、`count(DISTINCT (sku_id, item, event_type, event_timestamp))` も 36、期間が同じ。
4. **(決定: 手順 6 の 7 の (a))** 元の表 `component_stock_events` を `component_stock_events_backup` に改名し、**空の `component_stock_events` を、同じ定義で作り直す** (`iceberg/component-stock-tables.sql` の DDL)。改名の間に、書き込みがないこと。
   - 36 行は、`component_stock_events_dedup` に残す。これが、手順 6 の 6 (トピックへの再投入) の元になる。
   - 空の `component_stock_events` は、手順 6 の 7 で、読み手が、新しいトピックの 36 件から、作り直す (36 行、重複なし)。
5. `component_stock_events_backup` (4,047 行) と `component_stock_events_dedup` (36 行) は、数日、残してから、削除する (削除は、別に承認)。
- 作り直した表の `event_id` は、トピックの 36 件の値 (`min(event_id)` の UUID) になる。以後は、手順 3 の形 (`inventory-out-<p>-<o>`) で、追記される。混ざることを、許容する。

## 6. Kafka のトピック `dataproduct-inventory-events` を作り直す (**決定: 作り直す**、2026-12-21)

トピックには、重複を含む 4,047 件が入っている。重複の元データは、すでに無い (`inventory-out` は空)。本当のイベント 36 件は、手順 5 で、Iceberg から取り出せる。

**調べて分かったこと (読み取り)**

| 項目 | 内容 |
|---|---|
| B の KafkaTopic | `dataproduct-inventory-events`、10 パーティション、レプリカ 3、`retention.ms=604800000` (7 日)、`segment.bytes=1073741824`。リポジトリの元: `quarkusdroneshop-ansible/openshift/dataproducts/dataproduct-inventory-event-topics.yaml` |
| **ミラー** | B の MirrorMaker2 `mm2-extended` が、`dataproduct.*` をミラーしている。**A と C に、`shop-bsite.dataproduct-inventory-events` (末尾 4,047、重複を含む) がある** |
| このトピックを読む group (B) | `component-stock-flink-iceberg-events`、`inventory-analytics-flink`、`inventory-analytics-flink-iceberg` (`inventory-analytics` は、A の `shop-asite.dataproduct-order-events` も読む) |

**手順 (実行の日。それぞれ承認)**

1. **控え:** トピックの全件を、ファイルに保存する (`kafka-console-consumer --from-beginning`)。作り直しは、戻せない。A と C のミラーも、末尾の件数だけ控える。
2. **読み手を止める:** このトピックを読むジョブ (`component-stock-events-to-iceberg`、`inventory-analytics` の関連ジョブ) を、手順 4 で止めておく。
3. **B のトピックを作り直す:**
   - `oc delete kafkatopic dataproduct-inventory-events -n quarkusdroneshop-demo` (Topic Operator が、Kafka のトピックも消す。`delete.topic.enable` を確認する)。
   - 削除の完了を確認する (`kafka-topics.sh --describe` が、「存在しない」と返す)。
   - リポジトリの YAML (`dataproduct-inventory-event-topics.yaml`) を `oc apply` して、同じ設定で、作り直す。
4. **ミラーの後始末 (A と C):**
   - 先に、MirrorMaker2 `mm2-extended` (B) の、このトピックの複製が、再び、重複を書かないよう、**B のトピックを作り直したあとに**、A と C の `shop-bsite.dataproduct-inventory-events` を削除する。
   - MirrorMaker2 が、ミラー元の先頭 (オフセット 0) から、新しいトピックを、複製し直すのを確認する。複製が止まる場合は、`mm2-extended` の Pod を再起動する (承認が要る)。
   - A と C で、このミラーを読むジョブがあれば、止めておく (下流の確認は、手順 2 の #2)。
5. **読み手の group のオフセットを消す:** `component-stock-flink-iceberg-events`、`inventory-analytics-flink`、`inventory-analytics-flink-iceberg` (`kafka-consumer-groups.sh --delete --group …`)。トピックを消すと、古いオフセットが、新しいトピックの先を指し、読み手が、何も読まなくなる。
   - 同じ名前の group を、A と C の読み手が使っていないかも、確認する。
6. **本当の 36 件を、再投入する:**
   - 手順 5 の `component_stock_events` (36 行) から、トピックへ、一度きりの Flink SQL (`INSERT INTO <トピック> SELECT … FROM iceberg …`) で、36 件を書く。
   - 形式は、元のトピックと、同じ (Avro、サブジェクトも同じ)。`event_id` は、36 行の値をそのまま使う。
   - 再投入のジョブは、終わったら、止める。
7. **読み手を、新しいトピックの先頭から、再開する** (手順 7 の初回リリースで、新しい SQL に入れ替える)。Iceberg の `component_stock_events` は、**手順 5 で 36 行にした表に、重ねて、追記しない**ようにする:
   - 読み手 `component-stock-events-to-iceberg` が、新しいトピックの 36 件を、Iceberg に、さらに追記すると、**36 行が、2 回入る**。
   - **決定: (a)。** 手順 5 で、元の表を退避して、空の表を作り直しておく。読み手 (`component-stock-events-to-iceberg`) が、新しいトピックの先頭から、36 件を書いて、表を作り直す。
   - (b) (読み手を `latest-offset` で始める) は、採らない。トピックが、表と食い違っても、気づきにくいため。
   - 確認: 読み手が 36 件を読み終えたら、`component_stock_events` が、36 行で、`component_stock_events_dedup` と、内容が同じ。

**確認**
- B の `dataproduct-inventory-events`: 末尾の合計が 36。
- A と C の `shop-bsite.dataproduct-inventory-events`: 末尾の合計が 36。
- Iceberg の `component_stock_events`: 36 行、重複なし。
- 下流の集計 (`stockout_risk`、`inventory_turnover`): 値が、約 100 分の 1 になる。

**戻し方:** 手順 1 のファイルから、トピックを、再投入する (件数は、4,047 に戻るが、重複も戻る)。

## 6.5 `inventory-analytics` の停止・再開と、出力の掃除 (2026-12-21 に追記)

`dataproduct-inventory-events` を読む、B の 6 本は、重複を読んでいる。トピックを作り直す前に、止める。**この 6 本は、ArgoCD の管理ではなく、`ocpdeploy.sh` で投入されている。**

| 止める 6 本 (B) | 出力 |
|---|---|
| `insert-into_default_catalog.default_database.inventory_turnover` (2 本) | トピック `inventory_turnover` (upsert-kafka) |
| `insert-into_default_catalog.default_database.stockout_risk` | トピック `dataproduct-stockout-risk` |
| `insert-into_iceberg_catalog.dataproducts.inventory_turnover` (2 本)、`…stockout_risk` | Iceberg `inventory_turnover`、`stockout_risk` |

1. **止める** (手順 4 と同じ時点)。チェックポイントのある (Iceberg 側の 3 本) は、セーブポイント付きで止める。
2. **出力の掃除** (重複から作られた、約 100 倍の値):
   - Iceberg `inventory_turnover`、`stockout_risk`: 退避 (`…_backup`) して、空の表を作り直す。上流 (トピック) から、読み手が、作り直す。
   - Kafka の `inventory_turnover`、`dataproduct-stockout-risk` (upsert): 作り直す (消して、`oc apply`)。キーごとの最新の値だけなので、再計算で戻る。
   - 利用側 (Trino のビュー、Console、Developer Hub) が、空の期間に、何も表示しない可能性を、事前に知らせる。
3. **再開:** 手順 7 の後、`ocpdeploy.sh` の `dataproducts_submit_flink_jobs` と同じ処理で、`inventory-analytics` の SQL を、投入する (SQL は、`SET 'pipeline.name'` あり、チェックポイントあり)。
   - 古い名前 (`insert-into_…`) のジョブは、止めてある。重複して、二重に動かさない。
   - 読み始めは、`earliest-offset` で、新しいトピックの先頭 (36 件) から、再計算する。group (`inventory-analytics-flink`、`inventory-analytics-flink-iceberg`) は、手順 6 の 5 で、削除済み。
4. **確認:** `inventory_turnover` と `stockout_risk` が、36 件の入力から、計算される値 (手順 2 の #2 で控えた、重複の影響を受けた値の、約 100 分の 1)。

## 6.6 B の ArgoCD の土台 (手順 7 の前に、用意する)

B には、次が、ない (A には、ある)。順に、用意する:

| # | 内容 | 方法 | 状態の確認 |
|---|---|---|---|
| 1 | Application が `Unknown` のまま (ノード再起動のあとの古い状態) | `openshift-gitops` の application-controller の Pod を削除して、復旧を待つ (数分) | `quarkusdroneshop-*` が `Synced / Healthy` |
| 2 | Task `dataproducts-release`、Pipeline `release-datamesh-dataproducts` (`SITE` あり) | `oc apply -k pipeline/` (`quarkusdroneshop-cicd`) | Pipeline のパラメーターに `SITE` |
| 3 | Role `quality-gate-release` と、RoleBinding | B には、アプリ用に、すでにある可能性がある (確認する)。無ければ、`quarkusdroneshop-inventory/argocd/rbac.yaml` と同じ形で、作る | Pipeline の SA が、Application を `patch` できる |
| 4 | Application `dp-common` | `release/argocd/application-common.yaml` を `oc apply` (自動 Sync。ConfigMap `dp-release-scripts` だけ) | `Synced / Healthy` |
| 5 | Application `datamesh-inventory-event` | `release/gen_deploy.py` が生成する `application-bsite.yaml` を `oc apply` (**手動 Sync**) | `OutOfSync` のまま、止まる |

## 7. 初回リリース (ArgoCD で、B に入れる)

今は、B に ArgoCD の仕組みが無い (A だけ)。次を、順に行う (それぞれ承認):

1. リポジトリ: `python3 release/gen_deploy.py dataproduct-inventory-event --sites bsite --topics <KafkaTopic の YAML>` で、`sites/bsite/inventory-event/` と、`deploy/` を生成する。テストを通して、コミットする。
2. B に適用: `dataproducts-release` Task、`release-datamesh-dataproducts` Pipeline の更新 (**B には、旧版の Pipeline がある**。`SITE=bsite` で、B に絞る)、Application `dp-common`、`datamesh-inventory-event` (手動 Sync)。
3. `SITE=bsite`、`RELEASE_DRY_RUN=true` で、Pipeline を実行する。判定を確認する (新しいプロダクトなので、`manual` の見込み)。
4. ArgoCD の画面で、差分を確認して、**Sync** する。wave 0 (ConfigMap・KafkaTopic) → wave 1 (スキーマ登録) → wave 2 (ジョブの投入)。
5. 確認: 新しいジョブ (`inventory-event/stock-events` など) が、`RUNNING` で、**チェックポイントが完了**している。

## 8. 実行後の確認

| 確認 | 期待 |
|---|---|
| Flink の 5 本 | `RUNNING`、チェックポイント 完了 (間隔 10 秒) |
| `component_stock_events` | 36 行。重複なし (中身でも、`event_id` でも) |
| 新しいイベント (在庫の補充を 1 回、発生させる) | 1 回だけ追記される。JobManager を再起動しても、増えない |
| 下流の集計 (`stockout_risk`、`inventory_turnover`) | 値が、約 100 分の 1 になる (正しい値) |
| ArgoCD | `datamesh-inventory-event` が `Synced / Healthy` |

## 9. 戻し方

- Iceberg: `component_stock_events_backup` を、元の名前に戻す (改名)。
- ジョブ: Flink の画面で、保存した古い SQL を、投入し直す。
- トピック (案 A の場合): 戻せない。**作り直す前に、トピックの内容を、ファイルに保存する** (`kafka-console-consumer` で、全件を書き出す)。

## 10. 判断が必要なこと

1. ~~手順 6 のトピックの扱い~~ → **決定済み: 作り直す** (A と C のミラーも、作り直す)。
   - 手順 6 の 7: **決定済み (a)** (Iceberg の表を、空にして、トピックから作り直す)。
   - A と C の読み手: **なし** (2026-12-21 に確認)。A の Flink は order-events の 4 本だけ、C は lead-time・sales-trends の 6 本で、`shop-bsite.dataproduct-inventory-events` を読まない。どちらにも、このトピックの group (コミット済みのオフセット) がない。サイトごとの設定 (`release/gen_deploy.py` の `INVENTORY_EVENTS_TOPIC`) でも、A は自分のトピック、B は自分のトピック、C は `shop-asite.…` を読む形で、`shop-bsite.…` を読むサイトは、ない。
   - したがって、A と C のミラーは、読み手を止めずに、削除できる (手順 6 の 4)。実行の日に、もう一度、group の有無だけ確認する。
2. 手順 3 の `event_id` の形を、変えてよいか (下流が、形を決め打ちしていないか)。
3. 実行の日 (A のジョブの入れ替えとは、別の日)。
4. 重複を含む期間の集計 (在庫の集計) を、すでに、どこかで使っていないか (使っていれば、通知が要る)。

## 11. この手順書が確認していないこと

- 下流 (`inventory-analytics`、Trino のビュー、Developer Hub、Console) が、`event_id` の形を、決め打ちしているか。
- Iceberg の表の改名が、使えるか。Trino への書き込み権限があるか。
- 同じ問題 (`UUID()`) が、ほかのプロダクトにないか: `grep` では、`component-stock-job.sql` だけ (order-events は、すでに、決定的な ID)。
- `component_stock_current` と `quantity-*` の、再起動時の読み直しの影響の詳細 (upsert のため、小さいと見ている)。
- 実機での動作 (`argocd-release.md` の「確認していないこと」と同じ)。

## 12. 実施の記録 (B、2026-12-22)

実施した順序と、手順書からの違い。

| 順 | 内容 | 結果 |
|---|---|---|
| 1 | 控え: トピックとグループのオフセット、KafkaTopic の設定 (スクラッチパッド)、36 件の内訳 (CSV)、下流の行数 | 末尾の合計 4,047 (B/A/C)。下流: turnover 14 / risk 5 / current 18 |
| 2 | B の 12 本を止める (Kafka のみ 7 本は cancel、Iceberg 5 本はセーブポイント付き) | 動いているのは、触らない 4 本だけ |
| 3 | Iceberg: `component_stock_events_dedup` (36 行) を作り、3 表を `_backup` に改名して、空の表を作り直す | events 0 / backup 4,047 / dedup 36、turnover 0 / 14、risk 0 / 5 |
| 4 | B のトピック `dataproduct-inventory-events` を作り直し、読み手のグループ 3 つを削除 | 10 パーティション、RF 3、末尾 0 |
| 5 | A と C の `shop-bsite.dataproduct-inventory-events` を削除 | MM2 が、空で作り直した (Pod の再起動は不要) |
| 6 | 36 件の書き戻し (`maintenance/reseed-stock-events-from-iceberg.sql`、一度きりの Pod) | 末尾 36、ジョブ FINISHED |
| 6.5 | `inventory_turnover` を作り直し、A と C のミラーを削除。analytics の 6 本を、一度きりの Pod で投入 | 6 本 RUNNING |
| 7 | B の Pipeline のドライラン (`SITE=bsite`) → manual → `datamesh-inventory-event` を手動 Sync | Synced / Healthy。新しい 5 本 RUNNING、チェックポイント 10 秒 |
| 8 | 確認 | トピック 36、Iceberg `component_stock_events` 36 (重複なし)。turnover の restock 合計 594 (重複込み) → 0 から再計算。risk 5 → 1 から再計算 |

### 手順書からの違い

- **Kafka の全件の保存は、取らなかった。** Avro のバイナリは、コンソールのコンシューマーで書き出すと、再投入に使えない。控えは、Iceberg の `component_stock_events_backup` (4,047 行) と、A・C のミラー (手順 5 まで) だった。
- **zsh では、コマンドを変数に入れて、`$KT --delete …` と書くと、実行されない** (単語に分割されない)。関数で書く。この手順で、A と C のミラーの削除が、一度、実行されないまま「完了」と表示された。削除の確認は、一覧で行う。
- **`inventory-analytics` の再投入は、`ocpdeploy.sh` ではなく、一度きりの Pod** (`flink_submit.sh` と同じ処理) で行った。Registry は、在庫が B 自身、注文が A (`ORDER_EVENTS_REGISTRY_URL`)。
- **`inventory_turnover` (追記のトピック) は、作り直した。** `dataproduct-stockout-risk` (圧縮) は、キーごとに上書きされるので、そのまま。
- B の Pipeline、Task、`dp-common`、`datamesh-inventory-event` は、この実施で、初めて B に入れた (手順 6.6)。

### 未了

- `inventory-analytics` は、ArgoCD の管理外のまま。管理に入れるかは、別の判断。
- 退避した表 (`component_stock_events_backup`、`_dedup`、`inventory_turnover_backup`、`stockout_risk_backup`) の削除の時期は、あなたの判断。
- turnover と risk が、時間窓の経過で、増えていくこと (数時間後) の確認。
