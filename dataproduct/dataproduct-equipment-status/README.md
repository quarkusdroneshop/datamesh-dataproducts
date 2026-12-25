# Equipment Status

設備の状態。`factory` アプリが、トピック `dataproduct-equipment-status` に直接書くデータプロダクトである (Flink のジョブはない)。

| 項目 | 内容 |
|---|---|
| ドメイン | Manufacturing |
| 発行するアプリ | `quarkusdroneshop-factory` |
| トピック | `dataproduct-equipment-status` |
| キー | `equipmentId` |
| 鮮度 | 5 秒以内 |
| スキーマ | [schema/dataproduct-equipment-status.avsc](schema/dataproduct-equipment-status.avsc) |

## 品質の条件

- (定めていない)

## ほかの定義の場所

このディレクトリには、トピックと ArgoCD の定義を置かない (同じトピックを 2 か所から配らないため)。

- トピック: `quarkusdroneshop-ansible/openshift/factory-demo/kafka-topics.yaml`
- 画面の一覧: `datamesh-console/products.json`
- スキーマは、アプリ側にも同じものがある。ずれは `tests/check_dataproducts.py` の検査 G が見つける。変えるときは、両方を直す。
