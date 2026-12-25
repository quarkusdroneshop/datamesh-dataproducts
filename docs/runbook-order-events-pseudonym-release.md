# 手順書: order-events の仮名化と項目追加への切り替え

状態: **案 (未実施)**。2026-12-25 作成。実クラスタでは確認していません。
対象: A サイトの `order-events`、B サイトの `assembly-order-work`、web、reward の利用者。

## 0. 何が変わるか

| 対象 | 変更 |
|---|---|
| `dataproduct-order-events` | 名前と会員番号が `anon-…` になる。`promisedDueAt`、`partIds`、`deliveryOption`、`catalogVersion` を追加 |
| Iceberg の 2 表と Trino のビュー | 上の項目の列を追加 (`part_ids` は履歴だけ) |
| `assembly-order-work` の 2 ジョブ | 会員番号と名前を仮名にする |
| web | 購入履歴とポイントを、仮名で引く |

## 1. 方針 (Q10)

**重複を作らない切り替えにする。TRUNCATE と重複の除去はしない。**

1. SQL が変わったので、**古いセーブポイントからは再開しない**。Flink SQL の状態は、クエリが変わると引き継げないことがある。
2. 新しいジョブは、古いジョブが Kafka に残した読み取り位置から続ける (SQL は `scan.startup.mode = 'group-offsets'`)。読み直さないので、履歴に重複は入らない。
3. 状態は引き継がないので、**切り替えの前に、製造中の注文をなくす**。残ったまま切り替えると、次が起きる。
   - 注文と完成の通知の結び付け (7 日の interval join) ができず、完成のイベントが出ない。counter はこのイベントで注文を完了にするので、注文が完了にならない。
   - `order_events_current` の、切り替え前の注文の行が、切り替え後の分だけで上書きされる。

| 別案 | 内容 | 採らない理由 |
|---|---|---|
| earliest から読み直し、表を作り直す | 状態も作り直せる | Kafka の保持より古い履歴が消える。下流に、同じイベントがもう一度流れる |
| earliest から読み直し、後で重複を除く | 停止が短い | 除去の作業が要る。下流に重複が流れる |

**決定 (2026-12-25):** この方針で切り替える。

## 2. 事前の確認 (変更なし)

| # | 確認 | 合格の条件 |
|---|---|---|
| 1 | 実行中のジョブの名前 | A: `order-events/normalize`、`order-events-to-iceberg`。B: `assembly-order-work/dispatch`、`assembly-order-work/state` |
| 2 | 直近のチェックポイント | 2 分以内に成功している |
| 3 | 重複の件数を記録 | `SELECT count(*) - count(DISTINCT event_id) FROM iceberg.dataproducts.order_events_history` |
| 4 | 表の行数を記録 | 2 表の `count(*)` |
| 5 | ArgoCD の差分 | 想定した差分だけ |

## 3. 準備 (ジョブは動いたまま)

すべて承認が要ります。

1. A サイトで Secret を作る (`ocpdeploy.sh` の dataproducts の設定で作られる)。
2. B サイトに**同じ値**を渡す。

   ```bash
   PSEUDONYM_SECRET="$(oc get secret dataproducts-pseudonym -n quarkusdroneshop-demo -o jsonpath='{.data.secret}' | base64 -d)"   # A にログインした状態で
   ```

   B にログインし直し、この変数を付けて、同じ設定のコマンドを実行する。
3. 2 つの Secret の値が同じことを確認する (値は表示せず、ハッシュを比べる)。

   ```bash
   oc get secret dataproducts-pseudonym -n quarkusdroneshop-demo -o jsonpath='{.data.secret}' | shasum -a 256
   ```

4. Iceberg の列を追加する: `dataproduct/dataproduct-order-events/iceberg/orders-events-tables.sql` の `ALTER TABLE` の行を Trino で実行する。
   - **列を足すと、古いジョブの書き込み (列の数が合わない) は失敗しうる。** 5 の直前に実行する。
5. ビューを作り直す: `trino/orders-events-views.sql`。

## 4. 切り替え

1. **受付を止める。** 会場の受付を閉じ、注文を出さない。
2. **製造中の注文がなくなるのを待つ。** 注文状況の画面で、すべてが完了か取消になっていること。
3. もう一度、チェックポイントが成功するのを待つ (読み取り位置が Kafka に保存される)。
4. 4 本のジョブを、セーブポイント付きで止める (戻すときに使う)。

   ```text
   POST /jobs/<id>/stop {"targetDirectory": "s3://dataproducts/flink-savepoints", "drain": false}
   ```

   - パスを記録する。実行中が 0 本になったことを確認する。
   - **先に手で止めるのが要点。** 実行中の同名ジョブがなければ、`flink_replace.py` はセーブポイントを指定せずに投入する。
5. 3 の 4 と 5 を実行する。
6. ArgoCD で `datamesh-order-events` (A) と `datamesh-assembly-order-work` (B) を Sync する。
   - 品質ゲートの判定は `manual` になる見込み (配備の定義と表が変わるため)。
7. web を新しいイメージに差し替える (Deployment は Secret を読む)。

## 5. 確認

| # | 確認 | 合格の条件 |
|---|---|---|
| 1 | 4 本のジョブ | `RUNNING`。チェックポイントが成功している |
| 2 | 注文を 1 件出す | 完了になる。`order_events_history` の新しい行の名前が `anon-…` |
| 3 | 重複の件数 | 2 の 3 の値から増えていない |
| 4 | 会員で注文 | ポイントと購入履歴が画面に出る |
| 5 | 列 | 新しい行に `promised_due_at` が入る |

- ジョブが `INITIALIZING` のまま進まない場合は、`sink.transactional-id-prefix` を上げて投入し直す (過去に起きた)。

## 6. 戻し方

1. 新しいジョブを止める。
2. 追加した列を消す。**古い SQL は列の数が合わないと書けない。**

   ```sql
   ALTER TABLE iceberg.dataproducts.order_events_history DROP COLUMN IF EXISTS part_ids;
   -- promised_due_at、delivery_option、catalog_version も同様。order_events_current も
   ```

3. ビューを戻し、ArgoCD を前の版に Sync して、4 の 4 のセーブポイントから再開する。
   - 切り替え後に処理した分を、もう一度読むので、その分は重複する。

## 7. 残ること

- `orders-in` などの生のトピック、公開済みの古いレコード、Iceberg の過去の行には、実名が残ります。
- これまでのポイントは引き継がれません。同じお客様の購入履歴は、切り替えの前後で分かれます。
