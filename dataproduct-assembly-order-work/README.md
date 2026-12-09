# Assembly Order Work

Counter が QDCA10 / QDCA10pro に依頼した組立業務を、Inventory の在庫と束ねて、明細 (itemId) ごとの **現在状態** として公開するデータプロダクトである。

> 状態: ドラフト (定義・SQL・設定は変更済み。クラスタ未投入・SQL 未検証)。

## 役割と範囲

Counter と QDCA10 / QDCA10pro (組立) の **間に入る**。実際の注文の流れを担う。

1. **振り分け**: `orders-in` の組立依頼を一度受け、組立ライン (QDCA10 / QDCA10PRO) 宛ての明細に展開して `dataproduct-assembly-dispatch` へ出力する。QDCA10 / QDCA10pro はこれを購読する。
2. **状態管理**: 明細 (itemId) ごとの `workStatus` を `orders-in` / `orders-up` / `eighty-six` から畳み込み、Inventory の最新在庫 (`stockQuantity` / `stockStatus`) と束ねて `dataproduct-assembly-order-work` に出力する。

在庫が 0 でも dispatch は止めない (欠品は従来通り QDCA の `eighty-six` で検知)。在庫は状態に併記するだけ。このジョブが止まると組立依頼が QDCA に届かなくなる点に注意。

## 位置づけ

```
Counter → orders-in → Assembly Order Work (Flink, bsite) → dataproduct-assembly-dispatch → QDCA10 / QDCA10pro
                         ↑ component-stock-quantity / orders-up / eighty-six
QDCA → orders-up / eighty-six → OrderEvents (従来通り) → Counter
```

OrderEvents (`dataproduct-order-events`) は分析用として `orders-in` から従来通り発行され続ける。

## 入出力

| 区分 | 名称 | 内容 |
|---|---|---|
| 入力 | `orders-in` | Counter が受けた注文 (bsite では `shop-asite.orders-in`) |
| 入力 | `orders-up` / `eighty-six` | 組立完了 / 欠品 (状態の更新) |
| 入力 | `dataproduct-component-stock-quantity` | Inventory の品目別現在庫 |
| 出力 | `dataproduct-assembly-dispatch` | OrderEvent 互換 Avro (`ORDER_PLACED`, 明細単位, append)。QDCA が購読。subject `assembly-dispatch-value` |
| 出力 | `dataproduct-assembly-order-work` | itemId をキーにした現在状態 (upsert, compact) |

## QDCA 側の設定

`ORDERS_IN_TOPIC=dataproduct-assembly-dispatch`、`ORDERS_IN_REGISTRY_URL=<dispatch を書く (=Flink ジョブのある) サイトの Registry URL>`。デシリアライザは変更なし (eventType=ORDER_PLACED かつ lineItem.assemblyLine が自ライン宛てのみ処理)。

## スキーマ

- `schema/assembly-order-work.avsc` — subject `assembly-order-work-value`。
- `workStatus`: `REQUESTED` / `IN_PROGRESS` / `FULFILLED` / `OUT_OF_STOCK`
- `stockStatus`: `IN_STOCK` / `LOW` (5 未満) / `OUT` / `UNKNOWN`

## 未決事項

- `IN_PROGRESS` は現状の生トピックに該当イベントが無く出力されない (orders-up 到達 = 完了)。
- 在庫「LOW」の閾値 (現状 5)。
- 依頼時点の在庫か最新の在庫か (現状は最新の在庫を結合)。
- Iceberg / Trino への公開 (現状は Kafka のみ)。
