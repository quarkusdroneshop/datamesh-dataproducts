# データプロダクトの静的な検査

クラスタにも、ネットワークにも、触れません。Python 3 の標準ライブラリだけで動きます (追加の導入は、不要)。

```bash
python3 tests/check_dataproducts.py            # 問題があれば、終了コード 1
python3 tests/check_dataproducts.py --strict   # 警告も、エラーとして扱う
```

## 検査の内容

| | 内容 |
|---|---|
| A | Avro スキーマ (`*.avsc`): JSON として読める。型・名前・enum・default が正しい。null を含む union (任意の項目) に default がある (`BACKWARD` 互換のため) |
| B | SQL (`*.sql`): かっこ・引用符が閉じている。文が `;` で終わる。`${変数}` が、既知のものだけ (`KNOWN_VARS`) |
| C | Flink のジョブ: `INSERT` 先と `FROM`/`JOIN` の表が、同じファイルで定義されている (`CREATE TABLE` / `CREATE TEMPORARY VIEW`) |
| D | Flink の Avro の表 ⇔ スキーマ: 列がスキーマの項目と一致する。書き込む側 (シンク) は、必須の項目が欠けていない |
| E | Iceberg の DDL ⇔ Trino のビュー: ビューが読む表と列が、DDL にある |
| F | Flink から Iceberg への `INSERT` 先が、Iceberg の DDL にある |

## 検査しないこと (実機が必要)

- Flink ジョブが、実際に起動し、Kafka から読み、Iceberg に書くか
- Trino のビューが、実際に結果を返すか
- Apicurio に登録済みのスキーマとの互換性 (`BACKWARD`)
- SQL の厳密な構文 (Flink SQL と Trino SQL の文法の検査ではなく、構造の検査です)

## 変数を足すとき

SQL に、新しい `${変数}` を足したら、`check_dataproducts.py` の `KNOWN_VARS` にも足します。
あわせて、投入側 (`ocpdeploy.sh` の envsubst) が、その変数を埋めることを、確認してください。

## Pipeline で実行する (Tekton)

`pipeline/` に、このテストを実行する Pipeline `test-datamesh-dataproducts` があります (各サイトの `quarkusdroneshop-cicd`)。

```bash
oc apply -k pipeline/                 # Pipeline を入れる (共通の git-clone Task が、先に入っていること)
oc create -f pipeline/pipelinerun.yaml   # 実行する。別のブランチは GIT_REVISION を変える
```

- 既定は `--strict` (警告も失敗)。警告を許すときは、パラメータ `STRICT=false`。
- 対応する `.avsc` を持たない、派生のトピックの表は、`check_dataproducts.py` の `DERIVED_TABLES` に足す。
- 結果の最後の 1 行は、Pipeline の result `check-summary` に入る。
