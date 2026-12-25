# Production Result

指図ごとの生産実績。`production-control` アプリが、トピック `dataproduct-production-result` に直接書くデータプロダクトである (Flink のジョブはない)。

| 項目 | 内容 |
|---|---|
| ドメイン | ProductionControl |
| 発行するアプリ | `quarkusdroneshop-production-control` |
| トピック | `dataproduct-production-result` |
| キー | `workOrderId` |
| 鮮度 | 5 秒以内 |
| スキーマ | [schema/dataproduct-production-result.avsc](schema/dataproduct-production-result.avsc) |

## 品質の条件

- goodQty と defectQty は 0 以上

## ほかの定義の場所

このディレクトリには、トピックと ArgoCD の定義を置かない (同じトピックを 2 か所から配らないため)。

- トピック: `quarkusdroneshop-ansible/openshift/factory-demo/kafka-topics.yaml`
- 画面の一覧: `datamesh-console/products.json`
- スキーマは、アプリ側にも同じものがある。ずれは `tests/check_dataproducts.py` の検査 G が見つける。変えるときは、両方を直す。
