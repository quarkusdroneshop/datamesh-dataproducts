# Process Progress

工程の開始・完了・失敗。`factory` アプリが、トピック `dataproduct-process-progress` に直接書くデータプロダクトである (Flink のジョブはない)。

| 項目 | 内容 |
|---|---|
| ドメイン | Manufacturing |
| 発行するアプリ | `quarkusdroneshop-factory` |
| トピック | `dataproduct-process-progress` |
| キー | `workOrderId` |
| 鮮度 | 5 秒以内 |
| スキーマ | [schema/dataproduct-process-progress.avsc](schema/dataproduct-process-progress.avsc) |

## 品質の条件

- phase は開始・完了・失敗のいずれか

## ほかの定義の場所

このディレクトリには、トピックと ArgoCD の定義を置かない (同じトピックを 2 か所から配らないため)。

- トピック: `quarkusdroneshop-ansible/openshift/factory-demo/kafka-topics.yaml`
- 画面の一覧: `datamesh-console/products.json`
- スキーマは、アプリ側にも同じものがある。ずれは `tests/check_dataproducts.py` の検査 G が見つける。変えるときは、両方を直す。
