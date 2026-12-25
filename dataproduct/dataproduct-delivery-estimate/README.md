# Delivery Estimate

白と赤の数の組み合わせごとの納期見込み。`production-control` アプリが、トピック `dataproduct-delivery-estimate` に直接書くデータプロダクトである (Flink のジョブはない)。

| 項目 | 内容 |
|---|---|
| ドメイン | ProductionControl |
| 発行するアプリ | `quarkusdroneshop-production-control` |
| トピック | `dataproduct-delivery-estimate` |
| キー | `whiteQty`、`redQty` |
| 鮮度 | 5 秒以内 |
| スキーマ | [schema/dataproduct-delivery-estimate.avsc](schema/dataproduct-delivery-estimate.avsc) |

## 品質の条件

- 数量は 0 以上
- expiresAt は calculatedAt より後
- acceptable が true なら earliestDueAt がある

## ほかの定義の場所

このディレクトリには、トピックと ArgoCD の定義を置かない (同じトピックを 2 か所から配らないため)。

- トピック: `quarkusdroneshop-ansible/openshift/factory-demo/kafka-topics.yaml`
- 画面の一覧: `datamesh-console/products.json`
- スキーマは、アプリ側にも同じものがある。ずれは `tests/check_dataproducts.py` の検査 G が見つける。変えるときは、両方を直す。
