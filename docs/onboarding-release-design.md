# Topic オンボーディングの承認から Sync まで (設計・段階 2)

状態: **段階 2-1・2-2・2-3 (サイト側の処理。dry-run 先行) ・2-4 (C サイトで、実際の Sync を確認済み)・2-5 (main への取り込みの検出と付け替え。ユニットテストまで) まで実装済み。** 段階 1 (コミット → 検査 → 結果を承認の画面に出す) は、実機で動作確認済み。
前提となる既存の仕組み: [argocd-release.md](argocd-release.md) (プロダクトごと・サイトごとの Application、検査した版への固定、リリース可否の判定)。

## 決めたこと

| 項目 | 決定 |
|---|---|
| 承認で Sync したときに動くもの | 出力 Topic・スキーマ登録・**全項目コピーの Flink ジョブ** (元の Topic を、そのまま出力 Topic へコピーする) |
| 承認から Sync までの経路 | **サイト側が、承認を取りに行く** (Console は、各サイトの ArgoCD の鍵を持たない) |
| 版の扱い | 既存の方式を踏襲する: **検査した版 (コミット) に固定して Sync** する。`main` へのマージは、Sync の後 |

## 今の問題

段階 1 が作る `onboarding/<名前>/` は、定義 (`data-product.yaml`)・マッピングの雛形・README だけで、Sync しても動くものがない。
Sync で動かすには、既存のプロダクト (`dataproduct-order-events` など) と同じ形の配備物が要る。

## 全体の流れ

```
Developer Hub ─(1)依頼→ Console ─(2)全ファイルをコミット→ ブランチ dataproduct/<名前>
                          │                                        │
                          │                        (3) 検査 (Tekton・DH): 範囲・形式・Registry・既存の検査 A〜L・Sync の差分
                          │                                        │
                          └──(4) 承認の画面: 検査の結果 + PII の判定 (人) ──→ 承認の記録
                                                                    │
   サイト (A/B/C) の release パイプライン ──(5) 承認の一覧を取得 (サイト別)
        ├ (6) 承認のコミットを、もう一度検査 (改ざん・ずれの防止)
        ├ (7) Application dp-<site>-<名前> を、そのコミットに固定して Sync
        └ (8) 結果 (Synced / Healthy / 失敗) を Console に報告
```

## 1. 生成するもの (段階 2-1)

Console が、依頼の内容と、Registry の元スキーマから、**決定的に**作る (AI は使わない)。段階 1 の 3 ファイルに、次を足す。

| パス | 中身 |
|---|---|
| `dataproduct-<名前>/schema/<topic>.avsc` | Registry の最新のスキーマ (元の Topic と同じ) |
| `dataproduct-<名前>/flink/<名前>-job.sql` | 全項目コピー: 元の Topic の Avro の表 → `INSERT INTO` 出力 Topic の Avro の表。`SET 'pipeline.name' = '<名前>/copy'` (検査 L) |
| `dataproduct-<名前>/deploy/{topics,jobs}.yaml`・`kustomization.yaml` | 出力 KafkaTopic・Job。`release/gen_deploy.py` と同じ形 |
| `sites/<site>/<名前>/kustomization.yaml` | サイトの値 (Topic 名など) |
| `release/argocd/application-<site>-<名前>.yaml` | Application (手動 Sync)。パスは `sites/<site>/<名前>` |

- 検査の「変更が収まる範囲」を、`onboarding/<名前>/` に加えて、上の 4 つのパスだけに広げる。それ以外は、今までどおり NG。
- 生成した配備物には、既存の検査 A〜L (型の一致・トピックのつながり・ジョブ名の一意など) と、リリース可否の判定が、そのまま効く。新しいプロダクトは、判定が `manual` になる。
- 対象は、Avro (Confluent 形式) の Topic だけ。Registry に `<topic>-value` が無い Topic (JSON の可能性) は、生成しない (定義と雛形だけ)。
- Flink の読み始め (`scan.startup.mode`) の既定は、`group-offsets` (C サイトの初回リリースと同じ。履歴の二重の取り込みを防ぐ)。履歴をすべてコピーしたいときは、人が変える。
- **PII の有無で、生成の内容は変わらない。** 変わるのは、Sync を許すかどうか (次の節)。

## 2. 承認の記録と PII の判定 (段階 2-2)

承認の画面に、**PII の判定** (含まない / 含む) を、人が選ぶ欄を足す。選ぶまで、承認のボタンは押せない。

| 条件 | Sync |
|---|---|
| 判定が「含まない」で、検査が通っている | 許す |
| 判定が「含む」 | **許さない** (全項目コピーは、個人情報を、そのまま出力 Topic に流すため)。マスキングの入ったマッピングを、人が書いて、別に承認する |
| スキーマに PII らしい項目名 (`email`・`phone` など) がある | 「含まない」でも、承認の画面に警告を出し、判定の理由 (短い文) を必須にする |
| 検査が NG・または、検査したコミットが、伝えられたコミットと違う | 承認できない |

承認の記録 (Console): `{id, name, site, commit, pii, approved_at}`。承認した人の名前は、記録に含めない (過去事例の検索と同じ方針)。
サイト側が読む API: `GET /api/onboarding/approved?site=A` (サービス用のトークン必須)。承認済みで、まだ Sync していないものだけを返す。

## 3. サイト側のリリース (段階 2-3)

各サイトの `quarkusdroneshop-cicd` に、Task `dataproducts-onboarding-release` を置き、数分ごと (CronJob) に動かす。
**Console から、サイトへの通信は、要らない。** サイトが、Console の公開 URL (443) を読む。

動き (承認 1 件ごと・1 つずつ):

1. 承認のコミットを取得し、**もう一度**検査する (`check_onboarding.py` と `check_dataproducts.py`・リリース可否の判定)。NG なら、Sync せず、Console に「止めた理由」を報告する。
2. 判定された PII が「含まない」であることを、もう一度確かめる。
3. Application を、**そのコミット**に固定して作成・更新する (`targetRevision: <40 桁のコミット>`)。
4. Sync して、`Synced` と `Healthy` を待つ (既存の `dataproducts-release` と同じ待ち方)。
5. 結果を、Console に報告する (`POST /api/onboarding/<id>/released`・トークン必須)。画面に、Sync の結果が出る。

安全のための制限:

- **AppProject `dataproducts`** を作り、Application は、すべてこの Project に属させる。許す範囲を、次に絞る: リポジトリは、データプロダクトのリポジトリだけ / 配備先は、`quarkusdroneshop-demo` だけ / リソースは、ConfigMap・Job・KafkaTopic だけ。Application を作る権限が、クラスタ全体への権限にならないようにするため。
- 既存の Role (`quality-gate-release`: Application の get / list / patch) に、`create` を足す。ほかのリソースには、触れない。
- ジョブの名前は、`<名前>/copy` で一意。同じ名前の古いジョブは、既存の `flink_replace.py` が止める (初回は、何もない)。
- 失敗したら、そこで止める。自動のやり直しはしない (Console に報告して、人が見る)。

## 4. `main` への取り込み

固定したコミットは、ブランチにしかない。Sync の後に、人が、ブランチを `main` へ**マージコミット**で取り込む (squash は、固定したコミットが消えるので、使わない)。

- Sync が成功したら、Console が「`main` にマージしてください」を、提案に出す。
- サイト側の Task は、固定したコミットが `main` に入ったことを検出したら、`targetRevision` を `main` に付け替える (以後は、既存の判定に従う)。
- マージされないまま長く経つと、GitHub がコミットを消す前に、気づけるよう、Console が日数を出す。

## 5. 段階

| 段階 | 内容 | 確かめ方 |
|---|---|---|
| 2-1 (実装済み) | 生成 (Console `passthrough.py`)・検査の範囲を広げる (`dataproduct-<名前>/`・`sites/<site>/<名前>/`)・生成物を `main` の生成器の出力と比べる・既存の検査 A〜L にかける。J は、依頼が宣言した入力・出力の Topic を、書き手・読み手のある Topic として扱う | Sync なし。ローカルのテストと、DH での依頼 → 検査で確認できる |
| 2-2 (実装済み) | PII の判定の欄・承認の記録・`GET /api/onboarding/approved` | Console のテストと、DH の画面 |
| 2-3 (実装済み) | `release/onboarding_release.py` (Tekton の Task ではなく、CronJob が main から動かす標準ライブラリだけの処理)・`release/onboarding/` (AppProject・Role・CronJob)。初期値は `RELEASE_DRY_RUN=true` | **C サイトだけ**、今の接続情報で確認できる。A・B は、接続情報の更新が要る |
| 2-4 | 実機で Sync (C サイトで、検証用のプロダクトを 1 つ) | 確認後、削除する (Application・Job・KafkaTopic) |

## 6. 限界・まだ決めていないこと

- 全項目コピーは、元の Topic の項目を、そのまま出力する。**マスキングや項目の絞り込みは、できない。** それが要るプロダクトは、人がマッピングを書く (別の承認)。
- 出力 Topic のパーティション数・保持期間は、既定値 (人が、PR で変える)。
- 元の Topic のスキーマが、あとで互換性のない変更をされたとき、コピーのジョブが止まる。この検知は、既存の「スキーマの変更の検知」(変更検知) に任せる。
- Iceberg・Trino への出力は、作らない (Kafka の出力 Topic だけ)。以前から保留の「A サイト order-events の Iceberg の履歴の重複」の判断とは、独立。
- B・C・A の 3 サイトのうち、接続情報が有効なのは、今は C だけ (A・B は、再ログインが要る)。


## 6. サイト側の導入 (段階 2-3)

`release/onboarding/base/` (AppProject `dataproducts`・ServiceAccount と Role・CronJob) を、サイトごとの `release/onboarding/overlays/<asite|bsite|csite>/` (SITE だけが違う) で適用する。AppProject と Role は、Secret が無くても適用できる (CronJob は、Secret が無いと Pod が起動しないので、Secret を作ってから)。CronJob は、`main` の `release/onboarding_release.py` を、5 分ごとに動かす (検査のコードも、`main` のもの)。

```bash
# 1. Secret (Console の APPS_API_TOKEN = DH の Secret datamesh-console-apps のキー token。値を、画面やログに出さない)
TOKEN=$(KUBECONFIG=<DH の kubeconfig> oc get secret datamesh-console-apps -n datamesh-console -o jsonpath='{.data.token}' | base64 -d)
oc create secret generic console-onboarding-token -n quarkusdroneshop-cicd --from-literal=token="$TOKEN"   # KUBECONFIG は、そのサイトのもの
# 2. 適用 (サイトごとの overlay。例: A サイト)
oc apply -k release/onboarding/overlays/asite/
# 3. dry-run の確認: Job のログに「承認済み (C サイト): N 件 [DRY_RUN]」と、やることが出る
# 4. 本番にする: RELEASE_DRY_RUN を false にして、再適用
```

動きの安全装置: Console が返した内容を、疑って確かめる (名前・コミット・PII・サイト) / ブランチの先頭が、承認したコミットと違えば止める / 同じ名前の、ほかの Application は、上書きしない / Application の削除は、できない / 失敗したら、そこで止めて、Console に報告する (自動のやり直しは、しない)。

## 7. main への付け替えの条件 (段階 2-5・実装済み)

サイト側の処理は、毎回、承認のコミットに固定した Application を調べる。次の**すべて**を満たしたときだけ、`targetRevision` を `main` に付け替え、Console に `merged` を報告する。
- 固定したコミットが、`main` の祖先である (マージコミットで取り込まれた。squash・rebase は、祖先にならないので、付け替えない)。
- `sites/<site>/<名前>/` と `dataproduct-<名前>/` の内容が、`main` でも、承認したコミットと同じ (取り込み後に、`main` で手が入っていたら、固定したままにして、人が確認する)。
満たさないときは、何もせず、ログに理由を出す。dry-run では、付け替えない。
