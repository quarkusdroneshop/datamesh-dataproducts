# Order Tracking

注文の今の段階、納期の見込み、配送の状態。`counter` アプリが、トピック `dataproduct-order-tracking` に直接書くデータプロダクトである (Flink のジョブはない)。

| 項目 | 内容 |
|---|---|
| ドメイン | Fulfillment |
| 発行するアプリ | `quarkusdroneshop-counter` (A サイト) |
| トピック | `dataproduct-order-tracking` |
| キー | `orderId` |
| 鮮度 | 5 秒以内 |
| スキーマ | [schema/dataproduct-order-tracking.avsc](schema/dataproduct-order-tracking.avsc) |

## 品質の条件

- `eventId` と `orderId` は空でない。同じ状態の再送は、同じ `eventId` になる
- `stage` と `deliveryStatus` は空でない

## ほかの定義の場所

このディレクトリには、トピックと ArgoCD の定義を置かない (同じトピックを 2 か所から配らないため)。

- トピック: `quarkusdroneshop-ansible/openshift/factory-demo/kafka-topics.yaml`
- 画面の一覧: `datamesh-console/products.json`
- スキーマは、アプリ側にも同じものがある。ずれは `tests/check_dataproducts.py` の検査 G が見つける。変えるときは、両方を直す。
