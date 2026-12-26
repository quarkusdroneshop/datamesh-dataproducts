# データプロダクトの静的な検査

クラスタにも、ネットワークにも、触れません。Python 3 の標準ライブラリだけで動きます (追加の導入は、不要)。

```bash
python3 tests/check_dataproducts.py            # 問題があれば、終了コード 1
python3 tests/check_dataproducts.py --strict   # 警告も、エラーとして扱う
python3 tests/check_dataproducts.py --base HEAD~1   # 前のコミットと比べて、スキーマの後方互換も検査する
python3 tests/check_dataproducts.py --base origin/main --release-gate target/test-report   # リリース可否の判定 (docs/argocd-release.md)
python3 -m unittest discover -s tests          # 検査自体のテスト (欠陥を入れて、検出できることを確かめる)
```

ファイルの構成: `check_dataproducts.py` (検査の本体) / `dp_types.py` (型の解析と比較・Avro の互換性) / `dp_gate.py` (リリース可否の判定) / `dp_report.py` (HTML のレポート) / `test_*.py` (検査自体のテスト。`test_release_task.py` は、偽の `oc` で、Task `dataproducts-release` を動かす)

## 検査の内容

| | 内容 |
|---|---|
| A | Avro スキーマ (`*.avsc`): JSON として読める。型・名前・enum・default が正しい。null を含む union (任意の項目) に default がある (`BACKWARD` 互換のため) |
| B | SQL (`*.sql`): かっこ・引用符が閉じている。文が `;` で終わる。`${変数}` が、既知のものだけ (`KNOWN_VARS`) |
| C | Flink のジョブ: `INSERT` 先と `FROM`/`JOIN` の表が、同じファイルで定義されている (`CREATE TABLE` / `CREATE TEMPORARY VIEW`) |
| D | Flink の Avro の表 ⇔ スキーマ: 列がスキーマの項目と一致する。書き込む側 (シンク) は、必須の項目が欠けていない |
| E | Iceberg の DDL ⇔ Trino のビュー: ビューが読む表と列が、DDL にある |
| F | Flink から Iceberg への `INSERT` 先が、Iceberg の DDL にある |
| G | スキーマの複製のずれ: `datamesh-console/schemas/` とアプリ (`quarkusdroneshop-*`) の `.avsc` が、元 (`dataproduct/dataproduct-*/schema/`) と一致する。Flink が自動生成したスキーマ (`org.apache.flink.avro.generated`) は、項目名の構造だけを比べる。`eval/` の下は、警告 |
| H | 型の一致: Avro ⇔ Flink の Kafka の表を、名前だけでなく、型 (`BIGINT` と `INT`、`DECIMAL` の桁、`TIMESTAMP` の精度、`ROW` の中身) で比べる。読む側の `ROW` は、Avro より項目が少なくてよい。書く側 (シンク) は、少ないとエラー |
| I | Flink の `INSERT`: `SELECT` の列数が、書き込み先と同じ。`SELECT` の列が、読み込み元にある。型が、書き込み先に合う (数値の拡大は、許す。時刻の精度の違いは、警告)。名前が別の列と入れ替わっていると、警告 |
| J | トピックのつながり: 読むトピックを、書くもの (Flink のシンク、またはアプリ) がある。同じトピックの Avro subject が、表の間で一致する。書かれるのに読まれないトピックと、複数のプロダクトが書くトピックは、警告 |
| K | スキーマ進化: `--base` の git の版と比べて、Avro が後方互換 (新しいスキーマが、古いデータを読める) を保つ。新しい項目に default がない、型が読み書きできない、enum の記号の削除、`record` 名の変更を検出する |
| L | Flink ジョブの名前: すべてのジョブ (`STATEMENT SET` 1 つ、または、その外の `INSERT` 1 つ) の直前に、`SET 'pipeline.name' = '<プロダクト>/<名前>';` がある。名前は、リポジトリ全体で一意で、自動の名前 (`insert-into…`) ではない。ArgoCD のジョブ入れ替え (`docs/argocd-release.md`) が、この名前で、古いジョブを探して止める |

## アプリのトピックの一覧を直すとき (J)

Flink の外 (アプリ・Debezium) が書く / 読むトピックは、`check_dataproducts.py` の `APP_TOPICS_PRODUCED` / `APP_TOPICS_CONSUMED` に書いてあります。
アプリの `application.properties` のトピックを足したり、変えたりしたら、ここも直します (`shop-asite.` などの接頭辞は、書かない)。
`${ORDER_EVENTS_TOPIC}` のように、サイトで値が変わるものは、`VAR_TOPICS` で、論理的なトピックに対応づけます。

## スキーマ進化 (K) の使い方

`--base` に、比べる相手の git の版を渡します (例: `HEAD~1`、`origin/main`)。省略すると、進化の検査はしません。
Pipeline では、パラメーター `BASE` と `GIT_DEPTH` で渡します (浅い clone には、比べる版が無いので、`GIT_DEPTH` を、2 以上にします)。

## 検査自体のテスト

`test_check_dataproducts.py` は、実際のデータプロダクトを、一時のディレクトリに複製して、欠陥を 1 つずつ入れ、検査が止めることを確かめます (変異テスト)。
何も入れない状態が、エラー 0・警告 0 で通ること (誤検出が無いこと) も、確かめます。
検査を直したら、このテストを通してください。新しい検査を足したら、対応する欠陥のテストも足します。
`release/` のスクリプトは、偽の Flink・Apicurio のサーバーに対して、`test_release_scripts.py` が、確かめます。ArgoCD 用に生成したファイルの、ずれは、`test_release_deploy.py` が、検出します。
複製 (`datamesh-console` など) や `git` が無い環境では、該当のテストは、飛ばされます。

## テスト結果レポート (HTML)

```bash
python3 tests/check_dataproducts.py --html target/test-report --self-test-log <検査自体のテストの出力>
```

`target/test-report/index.html` に、他のアプリのテストレポートと同じ配色の、1 枚の HTML を書きます (合否、検査の種類ごと (A〜L)、プロダクトごと、エラーと警告の一覧、検査自体のテストの結果)。
Pipeline `release-datamesh-dataproducts` は、検査が失敗しても (`finally` で)、共通の Task `publish-test-report` で、このレポートを公開します。
URL は、`http://datamesh-dataproducts-test-report-quarkusdroneshop-cicd.apps.<クラスタ>/` です (Pipeline の result `report-url` にも出ます)。

## 検査しないこと (実機が必要)

- Flink ジョブが、実際に起動し、Kafka から読み、Iceberg に書くか
- Trino のビューが、実際に結果を返すか
- Apicurio に登録済みのスキーマとの互換性 (`BACKWARD`)。git の前の版との比較 (K) は、できる
- サイトごとに値が変わる変数 (`ORDER_EVENTS_TOPIC` など) の、サイトごとの解決 (今は、リポジトリ全体を、1 つの構成として検査する)
- SQL の厳密な構文 (Flink SQL と Trino SQL の文法の検査ではなく、構造の検査です)

## 変数を足すとき

SQL に、新しい `${変数}` を足したら、`check_dataproducts.py` の `KNOWN_VARS` にも足します。
あわせて、投入側 (`ocpdeploy.sh` の envsubst) が、その変数を埋めることを、確認してください。

## Pipeline で実行する (Tekton)

`pipeline/` に、このテストを実行する Pipeline `release-datamesh-dataproducts` があります (各サイトの `quarkusdroneshop-cicd`)。

```bash
oc apply -k pipeline/                 # Pipeline を入れる (共通の git-clone Task が、先に入っていること)
oc create -f pipeline/pipelinerun.yaml   # 実行する。別のブランチは GIT_REVISION を変える
```

- 既定は `--strict` (警告も失敗)。警告を許すときは、パラメータ `STRICT=false`。
- 対応する `.avsc` を持たない、派生のトピックの表は、`check_dataproducts.py` の `DERIVED_TABLES` に足す。
- 結果の最後の 1 行は、Pipeline の result `check-summary` に入る。
- `main` が更新されると、CronJob `dataproducts-report-refresh` が 2 分以内に検査とリリースの Pipeline (`AUTO_RELEASE=true`) を起動し、レポートを作り直す。影響のない変更は自動で Sync し、`manual` / `blocked` は Sync しない (`pipeline/report-refresh.yaml`)。プロダクトは `dataproduct/dataproduct-*` から自動で拾うので、一覧の手直しは要らない。
