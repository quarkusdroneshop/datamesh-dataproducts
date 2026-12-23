# 手順書: A サイト order-events の初回リリース (ArgoCD) と Flink JobManager のメモリ増設

状態: **実施済み** (2026-12-21 〜 22)。実施の記録は、手順 10。
対象: A サイト (`quarkusdroneshop-demo`)、FlinkDeployment `dataproducts-flink`、Application `datamesh-order-events` (手動 Sync、OutOfSync のまま)。

## 0. 背景 (2026-12-21 時点の調査結果)

| 項目 | 値 |
|---|---|
| 稼働中のジョブ | 4 本。名前は、`order-events-history-to-iceberg`、`order-events-current-to-iceberg`、ほか 2 本 (自動の名前の INSERT)。リポジトリの SQL (`order-events/normalize` など) とは、別の版 |
| チェックポイント | 60 秒ごと。`RETAIN_ON_CANCELLATION`。保存先は、`s3://dataproducts/flink-checkpoints`。セーブポイント先は、`s3://dataproducts/flink-savepoints` |
| HA | Kubernetes の HA (`s3://dataproducts/flink-ha`)。JobManager が落ちても、ジョブは、チェックポイントから復旧する |
| JobManager のメモリ | 上限 1 GiB に対し、実使用 約 999 MiB (約 98%)。ピークが上限と同じ。最後の OOMKilled は、12/21 01:02 UTC (再起動は 18 回) |
| 履歴 `order_events_history` | 681 行 / 異なる `event_id` 343 / 注文 149。期間 12/08 08:46 〜 12/21 07:22 (UTC) |
| 重複 | 338 件の `event_id` が、ちょうど 2 行ずつ。内容は、すべて同じ (完全な複製)。1 行だけの `event_id` は 5 件 |

重複を除いても、行数が減るだけで、履歴 (注文数、期間) は失われない。

## 1. 方針

1. **TRUNCATE はしない。** Kafka の保持 (7 日) より古い履歴 (12/08〜12/14 ごろ) は、戻せない。
2. 重複は、**テーブルを書き直して、1 行にまとめる** (手順 5)。
3. 初回の入れ替えでは、**新しいジョブが、Kafka を最初から読み直さない**ようにする (手順 4)。読み直すと、履歴に、再び重複が入る。
4. 念のため、読む側の安全網として、重複を除くビューを用意する (手順 6)。

## 2. 事前の確認 (変更なし)

| # | 確認 | 方法 | 合格の条件 |
|---|---|---|---|
| 1 | 実行中のジョブが 4 本とも `RUNNING` | `oc exec <jobmanager> -- curl -s localhost:8081/jobs/overview` | 4 本とも RUNNING |
| 2 | チェックポイントが、直近 2 分以内に完了している | `…/jobs/<id>/checkpoints` | `latest.completed` が新しい |
| 3 | 古いジョブの Kafka の `group.id` | Flink の画面で、各ジョブのソースの設定を見る | 履歴用が `order-events-flink-iceberg` か (手順 4 の前提) |
| 4 | Trino に書き込む権限がある | `trino … --execute "CREATE TABLE iceberg.dataproducts.tmp_probe (x int)"` のあと、`DROP TABLE` | 作れて、消せる (無ければ、手順 5 の方法を変える) |
| 5 | ArgoCD の Application の差分 | `datamesh-order-events` の差分を、画面で見る | 想定した差分だけ |
| 6 | 変更の時間帯に、注文が少ない | Console の画面 | (取りこぼしの影響を、小さくする) |

## 3. JobManager のメモリを 2 GiB に上げる

**変更するもの:** `quarkusdroneshop-ansible/openshift/dataproducts/flink-session-cluster.yaml` の `jobManager.resource.memory` (今は `"1024m"`) を、`"2048m"` にする。適用すると、JobManager が再起動する。

1. バックアップ: `oc get flinkdeployment dataproducts-flink -n quarkusdroneshop-demo -o yaml > <作業用>/flinkdeployment-before.yaml`
2. 変更して、適用 (承認が要る)。
3. 確認: JobManager の Pod が、1/1 Running になる。4 本のジョブが、`RUNNING` に戻る (HA により、最新のチェックポイントから復旧する)。
4. 確認: 使用量が、上限 (2 GiB) の 75% 以下か。`oc adm top pod`。
5. 戻し方: バックアップを、`oc apply`。

注意:
- 再起動の間 (数分)、4 本のジョブが止まる。Kafka にデータは溜まるので、取りこぼしはない。
- **ジョブの入れ替え (手順 4) とは、別の日、または、安定を確認したあとにする。** 同時に行うと、原因の切り分けができない。

## 4. 古い 4 本のジョブを止めて、入れ替える (初回の移行)

リポジトリの SQL とジョブの名前が違うので、`flink_replace.py` では、止められない。手で止める。

**前提:** 手順 2 の #3 で、`group.id` が分かっている。

1. 注文の入力を止められない場合は、時間帯を選ぶ。
2. 4 本を、**セーブポイント付きで止める** (Flink の画面、または REST の `stop`):
   `POST /jobs/<id>/stop {"targetDirectory": "s3://dataproducts/flink-savepoints", "drain": false}`
   - 4 本とも、セーブポイントのパスを、記録する。
   - 失敗したら、そこで止める (ジョブは、動いたままか、チェックポイントから残る)。
3. 古いジョブが、止まったことを確認する (`RUNNING` が 0 本)。
4. **新しいジョブの読み始めの位置を決める。** ここが、重複を防ぐ要点。

   | 案 | 内容 | 重複 | 取りこぼし |
   |---|---|---|---|
   | A | `scan.startup.mode = 'group-offsets'` (古いジョブが、Kafka に、コミットした位置から続ける) | ほぼなし | ほぼなし |
   | B | `earliest-offset` のまま (今の SQL) | **全件の読み直しで、重複が入る** | なし |
   | C | `timestamp` (止めた時刻) | 止めた時刻の前後で、少し | 少し |

   - 案 A を推奨する。ただし、古いジョブが、同じ `group.id` で、コミットしているかが前提 (手順 2 の #3)。違う場合は、案 C か、手順 5 のあとに、読み直しを許す案 B にする。
   - 履歴のジョブだけは、案 B にしないこと。
5. SQL を直して、コミットする (**初回だけ**。次のリリースで、`earliest-offset` に戻すかは、別に決める)。
6. 検査の Pipeline (`release-datamesh-dataproducts`) を、`RELEASE_DRY_RUN=true` で実行する (承認が要る)。判定は `manual` になるはず。
7. ArgoCD の画面で、差分と影響を確認して、`datamesh-order-events` を **Sync** する (承認が要る)。
8. 確認: 新しい 4 本が `RUNNING`、チェックポイントが完了する、`order_events_history` の行数の増え方が、通常どおり。

戻し方:
- 新しいジョブを止めて、セーブポイントから、古いジョブを再開する (古い SQL は、Flink の画面に残っている。再開には、同じ SQL が要る。**事前に、実行中の 4 本の SQL を、保存しておく**こと)。

## 5. 履歴の重複を消す

**前提:** 古いジョブが止まっている (手順 4 の 3 のあと、新しいジョブを投入する前)。書き込み中に行うと、行が、失われる。

1. バックアップ (行数の記録): `SELECT count(*), count(DISTINCT event_id) FROM iceberg.dataproducts.order_events_history` → 681 / 343。
2. 重複を除いた新しい表を作る (Trino に書き込む権限が要る。手順 2 の #4):
   ```sql
   CREATE TABLE iceberg.dataproducts.order_events_history_dedup
   WITH (format = 'PARQUET', partitioning = ARRAY['day(event_timestamp)', 'event_type'])
   AS SELECT event_id, order_id, event_type, event_timestamp, order_source, location,
             loyalty_member_id, order_status, line_item_id, line_item_name, line_item_price,
             line_item_status, assembly_line, source_domain, source_topic
      FROM (SELECT *, row_number() OVER (PARTITION BY event_id ORDER BY event_timestamp) AS rn
            FROM iceberg.dataproducts.order_events_history)
      WHERE rn = 1;
   ```
3. 検証: 新しい表が、343 行、`count(DISTINCT event_id)` も 343、注文 149、期間が同じ。
4. 入れ替え: 元の表を `order_events_history_backup` に改名し、新しい表を `order_events_history` に改名する。
   - 改名の間に、書き込みがないこと (ジョブが止まっている)。
5. 新しいジョブを投入したあと (手順 4 の 7) で、正常に追記されるのを確認する。
6. `order_events_history_backup` は、数日、残してから、削除する (削除は、別に承認)。

注意:
- Trino のビュー (`order_events_*` に依存するもの) が、元の表を指していると、改名で壊れる。事前に、依存するビューを調べる (`SHOW CREATE VIEW`)。
- Iceberg の改名が使えない構成なら、元の表の `DELETE` と `INSERT` で入れ替える方法に変える (この場合も、書き込みの停止が前提)。

## 6. 読む側の安全網 (ビュー)

`event_id` ごとに 1 行にしたビュー `order_events_history_unique` を作り、集計 (Real-time Sales Trends など) の入力を、このビューに向ける。
```sql
CREATE VIEW iceberg.dataproducts.order_events_history_unique AS
SELECT event_id, order_id, event_type, event_timestamp, order_source, location,
       loyalty_member_id, order_status, line_item_id, line_item_name, line_item_price,
       line_item_status, assembly_line, source_domain, source_topic
FROM (SELECT *, row_number() OVER (PARTITION BY event_id ORDER BY event_timestamp) AS rn
      FROM iceberg.dataproducts.order_events_history)
WHERE rn = 1;
```
- ビューの追加は、`auto` の変更 (新しいビュー) だが、**Iceberg の DDL と Trino のビューは、今は手動**。

## 7. 実行後の確認

| 確認 | 期待 |
|---|---|
| Flink の 4 本 | `RUNNING`。チェックポイントが、60 秒ごとに完了 |
| JobManager | 使用量が、上限の 75% 以下。再起動が増えない |
| `order_events_history` | 重複なし (`count(*) = count(DISTINCT event_id)`)。新しい行が追記される |
| ArgoCD | `datamesh-order-events` が `Synced / Healthy` |
| 集計の数字 | `ORDER_PLACED` の行数が、約 307 → 156 (重複除去後) に下がる。これは、正しい数字 |
| Console / Developer Hub | 影響を受ける側 (Real-time Sales Trends、Inventory Analytics など) に、異常がない |

## 8. 判断が必要なこと

1. 手順 4 の読み始めの位置 (A / B / C)。手順 2 の #3 の結果で決める。
2. 手順 5 を、Trino で行うか (書き込み権限の付与は、「今はしない」とした Lakekeeper の権限変更に関わる)。
3. 手順 3 と手順 4 を、別の日にするか。
4. 古い履歴 (12/08〜12/14) を、保持するか (推奨: 保持)。

## 8.1 決定したこと (2026-12-21)

- 重複の削除は、**Trino で行う** (書き込み権限の付与は、実行の直前に、人が承認する)。
- メモリ増設 (手順 3) と入れ替え (手順 4) は、**別の日に行う**。

## 8.2 手順 2 の #3 の結果 (A サイトの Kafka、読み取り)

| group.id | トピック | コミット済みの位置 | 備考 |
|---|---|---|---|
| `order-events-flink` | `orders-in`、`shop-bsite.orders-up` など | 遅れ (LAG) は 0 | メンバーなし (Flink は、コミットだけする) |
| `order-events-flink-iceberg` | `dataproduct-order-events` | 遅れは、パーティションごとに 2〜3 | 最後のチェックポイントの位置 |

- どちらの group にも、コミット済みの位置がある。したがって、手順 4 の**案 A (`group-offsets`) が、使える見込み**。
- 注意: 位置は、チェックポイントの完了のときに、コミットされる。セーブポイント付きで止めると、止めた地点の位置が、コミットされる。止める前の位置に戻ってしまう (遅れの 2〜3 件の再処理) 可能性は、小さいが、ある。

## 8.3 重複の本当の原因 (2026-12-22 の調査)

**原因は、同じ Kafka 書き込みジョブが、2 本動いていたこと。** Iceberg や、再起動の読み直しではない。

- A の Flink に、名前も構成も同じジョブが、2 本あった (`insert-into…order_events_from_orders_in_qdca10, …_qdca10pro, …_orders_up, …_eighty_six`。ID の先頭は `2101c261`、`240a014c`)。どちらも、4 つの入力を、全件読んで、`dataproduct-order-events` に書く。
- トピックを読むと、`eventId` (MD5) は 259 種類で、**すべて、ちょうど 2 回**入っていた (518 件)。トピックそのものが、2 重だった。Iceberg の履歴 (681 行 / 343 種類) は、それを、引き継いだもの。
- 手順 4 の古い名前のジョブは、リポジトリの SQL の名前と違うので、`flink_replace.py` が止められない。**何もしないと、3 本目が増える。**

### 実施したこと

- 2026-12-22: `240a014c…` を cancel (セーブポイントなし。もう 1 本が、同じ入力を、全件処理している)。`2101c261…` を残した。Iceberg の 2 本は、そのまま。
- 停止前後で、トピックの末尾は 1,295 のまま (新しい注文がなく、増えていない)。

### 決定 (2026-12-22)

- トピックにある重複 (518 件) は、**保持 (7 日) の期限切れに任せる** (作り直さない)。B と C のミラー (`shop-asite.dataproduct-order-events`)、B の inventory-analytics、C の集計、Iceberg の書き込みに、影響しない。ミラー先の重複も、各サイトで、7 日で消える。
- 作り直しは、しない。B のような書き戻しは、不要。

### 順序の見直し

1. (済) 重複している書き込みジョブを、1 本にする。
2. 新しい注文が入ったあと、トピックの新しい部分で、`eventId` が 1 回ずつであることを確認する (未確認)。
3. 手順 5: Iceberg の履歴の重複除去。履歴の書き込みジョブ (`order-events-history-to-iceberg`) を止めて行う。トピックには、12/28 ごろまで、重複が残るが、書き込みジョブは、コミット済みの位置から続けるので、読み直さない。
4. 手順 4: 残した 1 本を含めた、ジョブの入れ替えと、ArgoCD の初回リリース。**古い名前のジョブを、先に、止める** (止めないと、重複が戻る)。別の日。

## 8.4 ドライランの結果と、初回リリースの注意 (2026-12-22)

A で、ドライランを実行した (`test-datamesh-dataproducts-site-dry-r8lj2`、`SITE=asite`、`BASE=8c41f57`、`RELEASE_DRY_RUN=true`)。

| 項目 | 結果 |
|---|---|
| 検査 (`--strict`) | エラー 0 件、警告 0 件 |
| 判定 | **`auto`** (自動 Sync 1 件、人が判断 0 件)。対象は `datamesh-order-events` |
| 実行したこと | なし (ドライラン。`oc patch` を表示しただけ) |

**判定が `auto` になる理由:** `BASE` との差が、`flink/` の SQL の読み始めの変更だけで、ゲートの区分では「ジョブの中身だけの変更」に当たる。B のときは、配備の定義 (Job、KafkaTopic) が新しく入ったので、`manual` だった。

**危険:** ゲートは、「古い名前のジョブが、止まらずに、新しいジョブが増える」問題を、見ない。窓の前に、`AUTO_RELEASE=true` で Pipeline を実行すると、古いジョブが動いたまま、Sync が自動で始まり、**3 本目の書き込みが増える。**

**運用で防ぐ (決定):**
- A の Pipeline の `AUTO_RELEASE` の既定値は `false`。A に、この Pipeline を自動で起動するトリガーは、ない (確認済み)。
- **初回リリースでは、`AUTO_RELEASE=true` を使わない。** 窓の日は、ArgoCD の画面 (または、Application の `operation` の patch) から、**手動で Sync** する。Pipeline は、検査と判定を見るだけに使う (`RELEASE_DRY_RUN=true`)。
- 古い名前のジョブ (Kafka 書き込みの 1 本、Iceberg の 2 本) を、**先に止めて**から、Sync する (手順 4)。

## 9. この手順書が確認していないこと

- 古い 4 本のジョブの `group.id` と、Kafka にコミットされた位置 (手順 2 の #3)。
- Trino に書き込む権限、Iceberg の表の改名が、使えるか。
- Kafka に書く側の 2 本のジョブ (自動の名前の INSERT) の、入れ替えの影響。出力のトピックには、`exactly-once` の書き込みがあり、読み直しをすると、トピックにも、重複が出る可能性がある。
- 実機での動作 (`docs/argocd-release.md` の「確認していないこと」と同じ)。

## 10. 実施の記録 (A、2026-12-22)

| 時刻 (UTC) | 内容 | 結果 |
|---|---|---|
| 12/21 22:12 | 手順 3: JobManager のメモリを 2 GiB に | 完了 (再起動 0、4 本のジョブが、チェックポイントから復旧) |
| 12/22 00:5x | 原因の調査: 同じ Kafka 書き込みジョブが、2 本 | トピックの `eventId` (259 種類) が、すべて、2 回ずつ |
| 〃 | 片方 (`240a014c…`) を cancel | もう 1 本 (`2101c261…`) は、動き続けた |
| 〃 | 新しい注文のあと、トピックの新しい部分を確認 | `eventId` は、1 回ずつ (重複なし) |
| 01:16 | 窓の前の記録 (ジョブ、group の位置、FlinkDeployment、チェックポイントのパス) | `a-backup/` (スクラッチパッド) |
| 01:19 | 3 本を止める: Iceberg の 2 本はセーブポイント付き、Kafka の 1 本は cancel | RUNNING 0 本。セーブポイントのパスを記録 |
| 01:2x | Trino: 重複除去の表を作り、検証 (683 行 → 345 行、種類 345、注文 150、期間は同じ) | 一致 |
| 〃 | 元の表を `_backup` に改名、重複除去した表を `order_events_history` に | history 345 / backup 683 |
| 01:25 | ArgoCD で `datamesh-order-events` を手動 Sync | Synced / Healthy。新しい 2 本が RUNNING (チェックポイント 10 秒、失敗 0) |
| 〃 | 注文のあとの確認 | history 347 / 347、current 151 / 151、トピックの新しいイベントは、1 回ずつ |

窓の間 (約 6 分) は、トピックと Iceberg の新しいイベントが止まった。注文は、入力のトピックに、たまって、追いついた。

### 手順書からの違い

- **重複の原因が、想定と違った** (手順 8.3)。再起動の読み直しではなく、書き込みジョブの二重起動だった。先に 1 本にしてから、重複除去をした。
- **手順 4 と 5 を、1 つの窓にまとめた。** 止める → 重複除去 → 改名 → Sync。
- **読み始めは `group-offsets`** (`a663b05`)。止めた位置から続け、読み直しの重複は、出なかった。
- **Iceberg の 2 本は、1 本の `order-events-to-iceberg` になった** (リポジトリの SQL の構成)。history と current を、1 つのジョブで書く。
- **ゲートは `auto` と判定した** (手順 8.4)。`AUTO_RELEASE` は使わず、`operation` の patch で、手動 Sync した。
- 古い SQL は、保存していない (REST で取れない)。戻し方は、セーブポイントではなく、新しいジョブを止めて、退避した表を戻す形になる。
- 窓の前の確認で、Kafka のオフセットには、トランザクションの印が含まれる。トピックの件数は、オフセットの合計より、少ない。

### 未了

- トピック上の古い重複 (518 件) は、保持 (7 日) で、12/28 ごろに消える。B と C のミラーも、同じ。
- 退避した表 `order_events_history_backup` (683 行) の削除の時期は、あなたの判断。
- `group-offsets` を、次のリリースで、`earliest-offset` に戻すかは、別の判断。
- 古い SQL の保存 (将来の、戻し方のため)。
