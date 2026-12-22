# 手順書: C サイトの 3 プロダクトの初回リリース (ArgoCD)

状態: **実施済み (2026-12-22)。** 実施記録は §7。
対象: C サイト (`quarkusdroneshop-demo`)。Application `dp-csite-real-time-sales-trends`、`dp-csite-assembly-lead-time-qdca10`、`dp-csite-assembly-lead-time-qdca10pro` (手動 Sync、`OutOfSync` のまま)。
関連: `runbook-order-events-asite-first-release.md` (A)、`runbook-inventory-event-bsite-first-release.md` (B)。

## 0. 調査結果 (2026-12-22)

| 項目 | 値 |
|---|---|
| Flink の 6 本 (すべて RUNNING) | リードタイム 2 本 (`insert-into…qdca10_lead_time,iceberg…`、`…qdca10pro_lead_time,iceberg…`。Kafka と Iceberg を 1 本で書く)、売上トレンド 4 本 (`insert-into…sales_trends_5m`、`…sales_trends_daily`、`insert-into_iceberg…sales_trends_5m`、`…sales_trends_daily`) |
| チェックポイント | 6 本とも 10 秒。二重起動はない (A のような問題はない) |
| JobManager | メモリ 2 GiB、再起動 0 |
| 入力 | `shop-asite.dataproduct-order-events` (A のミラー、Registry は A の Apicurio) |
| Kafka の group | `sales-trends-flink`、`sales-trends-flink-iceberg`、`qdca10-lead-time-flink`、`qdca10pro-lead-time-flink`。どれも、コミット済み (合計 685)、遅れ 0 |
| Iceberg の重複 | `sales_trends_5m` 160 行 / 全列の種類 138、`sales_trends_daily` 160 / 138、`qdca10_lead_time` 116 / 108、`qdca10pro_lead_time` 45 / 44。重複の日付は 12/09〜12/12 (チェックポイントなしの時期の、読み直し)。キーが同じで内容が違う行 (リードタイム: qdca10 に 2 組、qdca10pro に 2 組) は、完全な複製ではない |
| ArgoCD | Pipeline (`SITE` あり)、Task、`dp-common`、3 つの Application を、C に作成済み。ドライラン (`SITE=csite`、`BASE=4516c92`) は、`manual` (3 件、自動 Sync 0)、検査はエラー 0・警告 0 |

## 1. 方針

1. **古い 6 本は、名前が違うので、`flink_replace.py` が止められない。先に、止めてから、Sync する** (A と同じ)。止めないと、同じ出力を、2 重に書く。
2. 新しいジョブは、**`group-offsets`** で、止めた位置から続ける (`c9bae3c`)。`earliest-offset` だと、集計が、読み直されて、重複する。初回リリースだけの設定。
3. Iceberg の重複は、**全列が同じ行だけを 1 つにする** (`SELECT DISTINCT`)。キーが同じで内容が違う行は、残す。決定 (2026-12-22)。
4. **`AUTO_RELEASE` は使わない。** 手動 Sync だけ。

## 2. 事前の確認 (済み)

- C の Pipeline、Task、`dp-common`、3 つの Application: 作成済み。ドライラン: `manual`。
- 実行中の PipelineRun: 0 件。DiskPressure: False。
- Trino への書き込み権限: **未確認** (窓の中で、`CREATE TABLE` が通るかで確認する。通らなければ、そこで止める)。

## 3. 窓

C の Trino: `https://dataproducts-trino-quarkusdroneshop-demo.apps.ocp.rs8bq.sandbox417.opentlc.com` (OAuth)。`--user` には、`--user` なしで実行したときのエラー「User <UUID> cannot impersonate …」の UUID を、環境変数 `TRINO_USER` に入れて使う (`export TRINO_USER=<UUID>`)。

### 3.1 窓の前の記録

- ジョブの ID、group の位置、FlinkDeployment を、保存する。
- 4 つの Iceberg 表の行数 (160 / 160 / 116 / 45) と、全列の種類数を、記録する (本書 0 の表)。

### 3.2 6 本を止める

- 売上トレンド 4 本とリードタイム 2 本を、**セーブポイント付きで止める** (`POST /jobs/<id>/stop {"targetDirectory": "s3://dataproducts/flink-savepoints", "drain": false}`)。パスを記録する。
- 止めたあと、`RUNNING` が 0 本であること。
- **注意 (状態の損失):** 新しいジョブは、止めた位置から読むが、**窓の途中の状態は、引き継がない。**
  - 売上トレンドの 5 分の窓 (止めた時点で開いている 1 つ) と、`daily` の、その日の窓は、再開後の分だけが集計される (少なく出る)。窓の境界の直後に、止めると、影響が小さい。
  - リードタイムは、注文の受付と完了を、突き合わせる (join) ので、止める前に受付済みで、再開後に完了する注文は、突き合わせられず、行が出ない。窓を短くする。

### 3.3 Iceberg の重複除去 (Trino、あなたの端末)

1. 重複を除いた表を作る:
```bash
trino --server https://dataproducts-trino-quarkusdroneshop-demo.apps.ocp.rs8bq.sandbox417.opentlc.com --external-authentication --user "$TRINO_USER" --execute "CREATE TABLE iceberg.dataproducts.sales_trends_5m_dedup WITH (format = 'PARQUET', partitioning = ARRAY['day(window_start)']) AS SELECT DISTINCT {c} FROM iceberg.dataproducts.{n}" 2>&1 | grep -v "^WARNING"
trino --server https://dataproducts-trino-quarkusdroneshop-demo.apps.ocp.rs8bq.sandbox417.opentlc.com --external-authentication --user "$TRINO_USER" --execute "CREATE TABLE iceberg.dataproducts.sales_trends_daily_dedup WITH (format = 'PARQUET', partitioning = ARRAY['day(window_start)']) AS SELECT DISTINCT {c} FROM iceberg.dataproducts.{n}" 2>&1 | grep -v "^WARNING"
trino --server https://dataproducts-trino-quarkusdroneshop-demo.apps.ocp.rs8bq.sandbox417.opentlc.com --external-authentication --user "$TRINO_USER" --execute "CREATE TABLE iceberg.dataproducts.qdca10_lead_time_dedup WITH (format = 'PARQUET', partitioning = ARRAY['day(fulfilled_at)']) AS SELECT DISTINCT {c} FROM iceberg.dataproducts.{n}" 2>&1 | grep -v "^WARNING"
trino --server https://dataproducts-trino-quarkusdroneshop-demo.apps.ocp.rs8bq.sandbox417.opentlc.com --external-authentication --user "$TRINO_USER" --execute "CREATE TABLE iceberg.dataproducts.qdca10pro_lead_time_dedup WITH (format = 'PARQUET', partitioning = ARRAY['day(fulfilled_at)']) AS SELECT DISTINCT {c} FROM iceberg.dataproducts.{n}" 2>&1 | grep -v "^WARNING"
```
2. 検証: 行数が、それぞれ 138 / 138 / 108 / 44 (全列の種類数) であること。
3. 退避と入れ替え (表ごとに、続けて):
```bash
trino --server https://dataproducts-trino-quarkusdroneshop-demo.apps.ocp.rs8bq.sandbox417.opentlc.com --external-authentication --user "$TRINO_USER" --execute "ALTER TABLE iceberg.dataproducts.sales_trends_5m RENAME TO iceberg.dataproducts.sales_trends_5m_backup" 2>&1 | grep -v "^WARNING"
trino --server https://dataproducts-trino-quarkusdroneshop-demo.apps.ocp.rs8bq.sandbox417.opentlc.com --external-authentication --user "$TRINO_USER" --execute "ALTER TABLE iceberg.dataproducts.sales_trends_5m_dedup RENAME TO iceberg.dataproducts.sales_trends_5m" 2>&1 | grep -v "^WARNING"
trino --server https://dataproducts-trino-quarkusdroneshop-demo.apps.ocp.rs8bq.sandbox417.opentlc.com --external-authentication --user "$TRINO_USER" --execute "ALTER TABLE iceberg.dataproducts.sales_trends_daily RENAME TO iceberg.dataproducts.sales_trends_daily_backup" 2>&1 | grep -v "^WARNING"
trino --server https://dataproducts-trino-quarkusdroneshop-demo.apps.ocp.rs8bq.sandbox417.opentlc.com --external-authentication --user "$TRINO_USER" --execute "ALTER TABLE iceberg.dataproducts.sales_trends_daily_dedup RENAME TO iceberg.dataproducts.sales_trends_daily" 2>&1 | grep -v "^WARNING"
trino --server https://dataproducts-trino-quarkusdroneshop-demo.apps.ocp.rs8bq.sandbox417.opentlc.com --external-authentication --user "$TRINO_USER" --execute "ALTER TABLE iceberg.dataproducts.qdca10_lead_time RENAME TO iceberg.dataproducts.qdca10_lead_time_backup" 2>&1 | grep -v "^WARNING"
trino --server https://dataproducts-trino-quarkusdroneshop-demo.apps.ocp.rs8bq.sandbox417.opentlc.com --external-authentication --user "$TRINO_USER" --execute "ALTER TABLE iceberg.dataproducts.qdca10_lead_time_dedup RENAME TO iceberg.dataproducts.qdca10_lead_time" 2>&1 | grep -v "^WARNING"
trino --server https://dataproducts-trino-quarkusdroneshop-demo.apps.ocp.rs8bq.sandbox417.opentlc.com --external-authentication --user "$TRINO_USER" --execute "ALTER TABLE iceberg.dataproducts.qdca10pro_lead_time RENAME TO iceberg.dataproducts.qdca10pro_lead_time_backup" 2>&1 | grep -v "^WARNING"
trino --server https://dataproducts-trino-quarkusdroneshop-demo.apps.ocp.rs8bq.sandbox417.opentlc.com --external-authentication --user "$TRINO_USER" --execute "ALTER TABLE iceberg.dataproducts.qdca10pro_lead_time_dedup RENAME TO iceberg.dataproducts.qdca10pro_lead_time" 2>&1 | grep -v "^WARNING"
```
4. 確認: 各表の行数が 138 / 138 / 108 / 44、`_backup` が 160 / 160 / 116 / 45。

### 3.4 手動 Sync

- 3 つの Application を、**順に**、手動 Sync する (`operation` の patch)。1 つずつ、wave 0 (ConfigMap・KafkaTopic) → wave 1 (スキーマ登録) → wave 2 (ジョブ投入) の完了を確認してから、次へ。
- 新しいジョブの名前: `real-time-sales-trends/sales-trends-5m`、`…/sales-trends-daily`、`…/sales-trends-5m-to-iceberg`、`…/sales-trends-daily-to-iceberg`、`assembly-lead-time-qdca10/lead-time`、`assembly-lead-time-qdca10pro/lead-time` の 6 本。

## 4. 実行後の確認

| 確認 | 期待 |
|---|---|
| Flink の 6 本 | `RUNNING`、チェックポイント 10 秒で、失敗 0 |
| 4 つの Iceberg 表 | 新しい注文のあとで、行が増える。複製が、増えない (全列の種類 = 行数) |
| Kafka の出力トピック | `dataproduct-sales-trends-5m`、`…-daily`、`dataproduct-assembly-lead-time-qdca10`、`…qdca10pro` に、新しいデータが入る |
| ArgoCD | 3 つとも `Synced / Healthy` |
| group の遅れ | 4 つの group で、遅れが、増え続けない |

## 5. 戻し方

- 新しいジョブを止める。Iceberg は、`_backup` の表を、元の名前に戻す。
- 古い SQL は保存できていない (REST で取れない)。セーブポイントから、元のジョブを再開することは、できない。戻した場合は、新しいジョブ (前の版の SQL を、リポジトリの履歴から使う) で、続ける。

## 6. この手順書が確認していないこと

- Trino の書き込み権限、Iceberg の改名が使えること (A と B では、使えた)。
- 新しいジョブが、止めた位置から、続けられること (遅れ 0 のはず)。
- **A のトピックの二重の期間 (12/14 ごろ以降) の集計**は、重複の分だけ大きい可能性がある。`DISTINCT` では、直らない。A のトピックが、12/28 ごろにきれいになったあと、再計算するかを、判断する。
- 3 つの Application の Sync が、互いに干渉しないこと (トピックは、プロダクトごとに分けた)。
- 実機での動作。

## 7. 実施記録 (2026-12-22、UTC)

- 事前確認: C の Trino に書き込み権限があることを、`CREATE TABLE` / `DROP TABLE` で確認した。
- 04:41 に窓を始める予定だったが、C のログインの期限が切れていて、再ログイン後の 05:02 から開始した。
- 状態の記録: 6 本が `RUNNING`、4 つの group の遅れは 0 (入力の終端 685)。
- 05:05:09 (5 分境界の 9 秒後) に、6 本を、セーブポイント付きで止めた。05:06:29 に、6 本とも `FINISHED`。
- Trino で、4 つの表を `SELECT DISTINCT` で作り直した。行数は、`sales_trends_5m` 138、`sales_trends_daily` 138、`qdca10_lead_time` 108、`qdca10pro_lead_time` 44 (期待どおり)。元の表は `_backup` に改名して残した (160 / 160 / 116 / 45)。
- 手動 Sync を、`dp-csite-real-time-sales-trends`、`dp-csite-assembly-lead-time-qdca10`、`dp-csite-assembly-lead-time-qdca10pro` の順に実施。3 つとも `Synced / Healthy`。新しい 6 本が `RUNNING`。窓は、約 25 分 (再ログインの待ちを除く)。
- 確認: チェックポイントは失敗 0 (売上トレンド 4 本は 132〜133 回)、4 つの group の遅れは 0。
- 新しい注文のあと、`sales_trends_5m` 138→139 (窓 50→51)、`sales_trends_daily` 138→139、`qdca10_lead_time` 108→109 (商品 106→107)。行数と種類の数が揃い、重複は出ていない。`qdca10pro_lead_time` は、この間に注文がなく、44 のまま。
- 古い `_backup` 表 (4 つ) は、残してある。削除の時期は、人が決める。
- 戻す必要は、なかった。
