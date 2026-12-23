# サーバレス基盤 (OpenShift Serverless / Knative)

データプロダクトの出力トピックを読む「サーバレス関数」の実行基盤。サイトごとに 1 回だけ適用する。

| 段階 | 内容 |
|---|---|
| 1 | B サイトに導入して、手で作った関数で動作を確かめる |
| 2 | Console で、関数の生成・承認・反映 (サイトは選択式) |
| 3 | A、C サイトへ展開 |

適用 (順番どおり。2 は、1 の CSV が Succeeded になってから):

    oc apply -f 01-operator.yaml
    oc get csv -n openshift-serverless -w
    oc apply -f 02-knative.yaml

`kafka_bootstrap` などサイト固有の値は、関数の側 (段階 2 の生成物) に持たせる。
