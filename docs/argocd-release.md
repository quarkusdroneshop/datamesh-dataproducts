# データプロダクトの ArgoCD リリース (設計)

状態: **設計と、`order-events` (asite) の試作まで。クラスタには、まだ何も適用していない。**

## 目的

データプロダクトを、**プロダクトごと・サイトごとに**リリースする。
スキーマの型の変更など、他のアプリに影響が出る変更は、ArgoCD で **OutOfSync のまま止め**、人が差分を見て Sync する。
影響の無い変更は、品質ゲートを通れば、自動で Sync する (アプリで作った仕組みと同じ)。

## 構成

| 単位 | 中身 |
|---|---|
| Application `datamesh-<product>` | サイト × プロダクト (A: 1 / B: 6 / C: 3)。手動 Sync。`sites/<site>/<product>` を見る |
| Application `dp-common` (サイトごとに 1 つ) | `release/base`。リリース用スクリプトの ConfigMap `dp-release-scripts` |
| `<product>/kustomization.yaml` | SQL とスキーマの ConfigMap (内容のハッシュ付きの名前) と、Job |
| `sites/<site>/<product>/` | サイトごとの値 (トピック名など)。base の外に置く (中に置くと kustomize が循環と判断する) |

ファイルは、`python3 release/gen_deploy.py <product> --sites <site,...>` で生成する。手で直さない (テストが、ずれを検出する)。

## Sync の順序

| wave | 内容 | 失敗したら |
|---|---|---|
| 0 | ConfigMap (SQL・スキーマ)・KafkaTopic | |
| 1 | `register_schemas.py`: Apicurio にスキーマを登録 | 互換性の違反 (HTTP 409) は、**Sync を止める**。古いスクリプトは、警告にして続けていた |
| 2 | `flink_replace.py` → `flink_submit.sh`: 同名のジョブを止めて、投入 | 同名のジョブが複数ある・セーブポイントに失敗 → **何も投入せず、止める** |

## ジョブの入れ替え

- ジョブは、`SET 'pipeline.name' = '<プロダクト>/<名前>';` の名前で特定する (検査 L が、必須・一意・自動の名前の禁止を確かめる)。
  - Flink の自動の名前は、同じ表への INSERT で重複する (例: `inventory_turnover` への 4 本のうち、2 本ずつが同名)。
- 止め方は、`MODE=savepoint` (既定) と `MODE=cancel`。
  - `savepoint`: セーブポイント付きで止め、その地点から再開する。
  - `cancel`: 状態を引き継がない。Kafka の再読込みの設定 (`scan.startup.mode`) に従う。
- SQL を変えて、状態が合わなくなると、再開に失敗する。その場合、古いジョブは、すでに止まっている。
  ログに、止めたジョブのセーブポイントが出る。`MODE=cancel` にして、Sync し直す。

## 初回の移行 (プロダクトごとに、1 回だけ)

今、実行中のジョブには、名前が付いていない (Flink の自動の名前)。そのままで、最初の Sync をすると、**古いジョブが止まらず、新しいジョブと二重に動く**。
最初の Sync の前に、そのプロダクトの古いジョブを、セーブポイント付きで、手で止める。
(対象は、Flink の画面 `dataproducts-flink-console` の、そのプロダクトの INSERT。B サイトの例は、`customer_360`、`customer_events_history` など。)
`flink_replace.py` は、同名のジョブが複数あると、何も止めずに失敗する。

## リリース可否の判定 (`tests/dp_gate.py`)

```bash
python3 tests/check_dataproducts.py --strict --base origin/main --release-gate target/test-report --html target/test-report
```

git の版 (`--base`) と今の内容を比べ、**プロダクトごと**に、次のどれかを決める。結果は、`release-gate.json` と `release-decision` (全体の判定) に書く。HTML のレポートにも、表で載る。

| 判定 | 意味 | ArgoCD での扱い |
|---|---|---|
| `unchanged` | 変更なし | Sync しない |
| `auto` | 他に影響しない変更だけ | 品質ゲートを通れば、自動で Sync してよい |
| `manual` | 他のプロダクト・アプリ・利用者に、影響しうる変更 | OutOfSync のまま止める。人が、差分と影響を見て、Sync する |
| `blocked` | 検査のエラー (複製のずれ・型の不一致など) がある、または、git の版と比べられない | Sync しない。人が直す |

**`manual` にする変更** (どれか 1 つでも):

| 対象 | 変更 |
|---|---|
| Avro | 項目の削除・改名 / 型の変更 (広げる変更を含む) / null 可への変更 / enum の記号の削除・追加 / default の無い項目の追加 |
| トピック | 書いていたトピックを書かなくなる / Avro subject の変更 |
| Iceberg | 表・列の削除 / 列の型の変更 |
| Trino | ビューの削除・定義の変更 (利用者の結果が、変わりうる) |
| 配備 | Job・スクリプト (`release/`)・サイトの値 (`sites/`)・KafkaTopic の変更 / 新しいプロダクト / 削除 |

**`auto` のまま通す変更**: 任意の項目 (default あり) の追加 / Iceberg の列の追加 / 新しいビュー / Flink ジョブの中身の変更 (書くトピックとスキーマは、同じ)。

- **影響を受ける側**も、一覧に出す: 同じトピックを読む他のプロダクトの Flink の表、アプリ (`APP_TOPICS_CONSUMED`)、スキーマの複製 (`datamesh-console` など)、Trino の利用者。
- 検査 K (後方互換の違反) は、`--release-gate` のとき、**エラーにしない** (注記)。人が判断して Sync できる変更を、Pipeline の失敗にしないため。判定は、`manual` になる。
- 比べられないとき (版が無い・git が使えない) は、`blocked` にする (自動 Sync をさせない)。
- 出力の `auto_sync` と `hold` は、Application の名前の一覧。次の `argocd-release` 相当の Task が、`auto_sync` だけを Sync し、`hold` は、OutOfSync のまま残す。
- Pipeline `release-datamesh-dataproducts` (旧名 `test-datamesh-dataproducts`。2026-12-23 に改名。検査に加えて、リリースもするため。実行済みの記録は、旧名のまま残る): パラメーター `BASE` (例: `origin/main`) と `GIT_DEPTH` (その版に届く深さ。例: 50) を渡すと、判定する。結果は、Pipeline の result `release-decision`。

**限界**
- Flink ジョブの中身の変更で、出力される値の意味が変わる場合 (計算式の変更) は、検出できない (`auto` になる)。
- Avro の型の比較は、名前つきの型の参照を解決した構造で行う。`doc`・`aliases` の変更は、無視する。
- 利用者 (アプリ・BI) の一覧は、`APP_TOPICS_CONSUMED` の手書きの一覧に頼る。

## 判定を ArgoCD に反映する (Task `dataproducts-release`)

Pipeline のパラメーター `AUTO_RELEASE=true` (と `BASE`) のとき、検査の後で、Task `dataproducts-release` が動く (既定は false: 判定するだけで、何も変えない)。
`RELEASE_DRY_RUN=true` なら、やることを表示するだけ。

| 判定 | Task がすること |
|---|---|
| `auto` | Application を、**検査した版 (コミット)** に固定して、Sync し、`Synced` と `Healthy` を待つ (プロダクト 1 つずつ。失敗したら、そこで止める) |
| `manual` | 同じ版に固定し、注釈 (`quarkusdroneshop.io/quality-gate=manual`、理由) を付けて、**OutOfSync のまま**止める。人が、差分と影響を見て、ArgoCD の画面から Sync する |
| `blocked` | 版は変えず、注釈だけ付ける (壊れた版を、Sync の候補に、見せない) |

- `main` の更新では、CronJob `dataproducts-report-refresh` が `AUTO_RELEASE=true` で起動する (`BASE` は、最後に成功した自動リリースの版)。
- `auto` でも、前の `manual` が Sync されていない Application は、保留のままにする。
- 定義の変更で ConfigMap の名前が変わると、古いものが残り、Application は `OutOfSync` になる。Task は、残りが ConfigMap だけなら、その ConfigMap だけを指定した Sync (`prune: true`。フックの Job は動かない) で削除する。KafkaTopic などが含まれるときは、何も削除せず、警告を出して成功にする (人が確認して Prune する)。
- 人が保留 (`manual`) を Sync して、古いリソースの残りで `OutOfSync` のままでも、固定した版の Sync が成功していれば、次の自動の変更は保留しない。
- 検査にエラーがあると、検査の Task が失敗し、この Task は動かない (止まる側に倒れる)。
- Task は、`release-gate.json` を読まず、`release-auto-sync` と `release-hold` (平文) を読む。理由の文字は、JSON に埋める前に、引用符などを取り除く。
- ArgoCD への権限は、アプリの `argocd-release` と同じ Role (`quality-gate-release`、`openshift-gitops` の Application の get / list / patch)。
- Pipeline の result: `release-decision` (判定) と、`release-summary` (`auto-synced=<数> held=<数> skipped=<数>`)。
- Pipeline の result `argocd-url`: ArgoCD の画面の URL (`https://<ArgoCD>/applications`)。最終タスク `show-argocd-url` が、いつも (AUTO_RELEASE が false でも、BASE が空でも) 返し、ログにも `ArgoCD: <URL>` と出す。Route が読めなくても、Pipeline は失敗しない (空になる)。保留 (`manual`) のプロダクトの個別の URL は、これまでどおり、`dataproducts-release` のログに出る。
- Application が無いプロダクトは、飛ばす (`skipped`)。

## サイトで絞る (`SITE` / `--site`)

クラスターごとの Pipeline が、**そのサイトに配備するプロダクトだけ**を対象にする。
Pipeline のパラメーター `SITE` (例: A クラスターは `asite`)、または `check_dataproducts.py --site asite`。**空なら、今までどおり、全サイト。**

| 対象 | `SITE` あり |
|---|---|
| リリースの判定 | `sites/<SITE>/<プロダクト>/kustomization.yaml` があるプロダクトだけ (比べる版にあったものも含む)。ほかのサイトだけのプロダクトは、`other_site_products` に載せるだけで、判定 (`release-decision`、`hold`、`auto_sync`) に入れない |
| 変更ファイル | `sites/<別のサイト>/…` の変更は、無視する。`release/` の変更は、そのサイトに配備するプロダクトだけに影響する |
| Application | `datamesh-<プロダクト>` だけ (`auto_sync` と `hold`)。反映の Task は、変えていない |
| **検査 (エラーと警告)** | 全プロダクトに行う (レポートも全体)。ただし、**Pipeline を止める条件**は、(a) そのサイトのプロダクトのエラー、(b) プロダクトに分けられないエラー (`topics`、`iceberg/`、`git`、`release/`、`sites/`、複製など。共通) だけ。別のサイトのプロダクトのエラーは、件数を表示して、止めない |

- 判定できないものは、止める側に倒す (共通として扱う)。
- どのサイトにも配備していないプロダクト (例: `customer-360`) は、`SITE` を指定すると、判定の対象外になる (まだ、ArgoCD 化していないため)。ArgoCD 化したら、`sites/<サイト>/` に足すと、対象に入る。
- `SITE` を指定しないと、B だけの変更でも、A の Application まで `hold` になる (全サイトの Application が、1 つのプロダクトに紐づくため)。複数のサイトを足す前に、`SITE` を渡すこと。
- `pipeline/pipelinerun.yaml` は、`SITE=asite` を渡す (クラスターに合わせて変える)。

## 今は、やっていないこと (後続の手順)

1. **クラスタでの確認**: Task と Pipeline の適用、`RELEASE_DRY_RUN=true` での実行。`AUTO_RELEASE` が false のとき、Task が飛ばされて、Pipeline の result `release-summary` が空になる動きは、実機で未確認。
2. **Iceberg の DDL と Trino のビュー**: 今は手動。Trino が OAuth2 (Keycloak) なので、投入専用のサービスアカウント (`dataproducts-deployer`) と、`trino-access-control-rules.json` の権限が要る。
3. **Application の作成と、RBAC** (`openshift-gitops`)。`dp-common` の Application。
4. **B・C サイトのプロダクト**。B/C から order-events を読むには、`ORDER_EVENTS_REGISTRY_URL` (asite の Registry URL。サイトごとに変わる) を、overlay に足す。
5. **`ocpdeploy.sh` の整理**: `openshift/dataproducts/*-topic*.yaml` は、ArgoCD 側 (`deploy/topics.yaml`) に複製した。移行が終わったら、片方を消す (元が 2 つになるのを避ける)。

## 確認していないこと

- 実機での動作 (Job の起動、Flink REST の応答、セーブポイントからの再開)。スクリプトは、偽の Flink・Apicurio のサーバーに対して、テストしてある (`tests/test_release_scripts.py`)。
- Job のイメージ (`ubi9/python-311`、`apache/flink:1.19-java17`)。Red Hat の署名サーバーの障害のとき、`registry.access.redhat.com` のイメージは、取得に失敗する。
- Flink の jar を、毎回 Maven から取る (今のスクリプトと同じ)。外に出られない環境では、失敗する。

## プロダクトの足し方

1. `flink/*.sql` の、すべてのジョブに、`SET 'pipeline.name'` を付ける (検査 L)。
2. `python3 release/gen_deploy.py <product> --sites <site> [--topics <KafkaTopic の YAML>]`
3. `python3 -m unittest discover -s tests` と、`python3 tests/check_dataproducts.py --strict`

- Flink ジョブが無く、スキーマ (`schema/*.avsc`) だけのプロダクト (`assembly-line-qdca10` / `qdca10pro`) も、足せる。スキーマ登録の Job (wave 1) だけを作り、ジョブの入れ替え (wave 2) と、サイトごとの値の ConfigMap は、作らない。
- bsite で、SQL が `${ORDER_EVENTS_REGISTRY_URL}` を使うプロダクトには、A の Registry URL を、サイトの値に入れる (order-events は、A のミラーから読むため)。Sandbox を作り直したら、再生成する。

## B サイトの追加 (2026-12-23)

B サイトの 6 プロダクトのうち、`inventory-event` 以外の 5 つに、Application が無かった。足した: `customer-360` / `inventory-analytics` / `assembly-order-work` / `assembly-line-qdca10` / `assembly-line-qdca10pro`。A (1) と C (3) は、揃っていた。

- Application は、どれも**手動 Sync**。作っただけでは、クラスタは変わらず、`OutOfSync` と出る。
- KafkaTopic (`deploy/topics.yaml`) は、B で動いているトピックの設定を、そのまま写した (`inventory_turnover` は、KafkaTopic が無く、Kafka に直接ある)。
- **Sync する前に** (上の「初回の移行」と同じ注意):
  - `customer-360`: 動いているジョブの名前が、自動の名前 (`insert-into_…`) のまま。SQL には名前が付いているので、そのまま Sync すると、二重に動く。先に、古い 2 本を、セーブポイント付きで止める。
  - `inventory-analytics` は、`earliest-offset` で読む。入れ替えても、セーブポイントから再開するが、Iceberg の履歴が重複しないか、Sync 前に確かめる。
  - `assembly-order-work` の `dispatch` を、`earliest` で読み直すと、組立が二重になる (README の注意)。
  - `assembly-line-qdca10(pro)` は、同じ subject `orders-up-event-value` を、2 つの Application が登録する (中身が同じなので、2 回目は何も変わらない)。
