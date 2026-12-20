# データプロダクトの ArgoCD リリース (設計)

状態: **設計と、`order-events` (asite) の試作まで。クラスタには、まだ何も適用していない。**

## 目的

データプロダクトを、**プロダクトごと・サイトごとに**リリースする。
スキーマの型の変更など、他のアプリに影響が出る変更は、ArgoCD で **OutOfSync のまま止め**、人が差分を見て Sync する。
影響の無い変更は、品質ゲートを通れば、自動で Sync する (アプリで作った仕組みと同じ)。

## 構成

| 単位 | 中身 |
|---|---|
| Application `dp-<site>-<product>` | サイト × プロダクト (A: 1 / B: 6 / C: 3)。手動 Sync。`sites/<site>/<product>` を見る |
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

## 今は、やっていないこと (後続の手順)

1. **リリース可否の判定**: `check_dataproducts.py --base <版>` の結果 (K・H・J) と、変わったプロダクトの判定 (`--changed-from`)、`release-gate.json`、利用側の影響の一覧。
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
