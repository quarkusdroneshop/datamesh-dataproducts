# Parts Catalog

部品と組み合わせの条件。`production-control` アプリが、トピック `dataproduct-parts-catalog` に直接書くデータプロダクトである (Flink のジョブはない)。

| 項目 | 内容 |
|---|---|
| ドメイン | ProductionControl |
| 発行するアプリ | `quarkusdroneshop-production-control` |
| トピック | `dataproduct-parts-catalog` |
| キー | `partId` |
| 鮮度 | 定めていない |
| スキーマ | [schema/dataproduct-parts-catalog.avsc](schema/dataproduct-parts-catalog.avsc) |

## 品質の条件

- price と extraSeconds は 0 以上

## ほかの定義の場所

このディレクトリには、トピックと ArgoCD の定義を置かない (同じトピックを 2 か所から配らないため)。

- トピック: `quarkusdroneshop-ansible/openshift/factory-demo/kafka-topics.yaml`
- 画面の一覧: `datamesh-console/products.json`
- スキーマは、アプリ側にも同じものがある。ずれは `tests/check_dataproducts.py` の検査 G が見つける。変えるときは、両方を直す。
