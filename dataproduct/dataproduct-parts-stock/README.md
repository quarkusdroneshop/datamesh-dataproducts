# Parts Stock

オプション部品の在庫。`inventory` アプリが、トピック `dataproduct-parts-stock` に直接書くデータプロダクトである (Flink のジョブはない)。

| 項目 | 内容 |
|---|---|
| ドメイン | ProductionControl |
| 発行するアプリ | `quarkusdroneshop-inventory` |
| トピック | `dataproduct-parts-stock` |
| キー | `partId` |
| 鮮度 | 5 秒以内 |
| スキーマ | [schema/dataproduct-parts-stock.avsc](schema/dataproduct-parts-stock.avsc) |

## 品質の条件

- quantity と restockSeconds は 0 以上

## ほかの定義の場所

このディレクトリには、トピックと ArgoCD の定義を置かない (同じトピックを 2 か所から配らないため)。

- トピック: `quarkusdroneshop-ansible/openshift/factory-demo/kafka-topics.yaml`
- 画面の一覧: `datamesh-console/products.json`
- スキーマは、アプリ側にも同じものがある。ずれは `tests/check_dataproducts.py` の検査 G が見つける。変えるときは、両方を直す。
