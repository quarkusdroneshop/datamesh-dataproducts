# Delivery Performance (納期遵守分析)

回答した納期と、実際の完了の差。明細 (`lineItemId`) ごとに 1 行。

| 項目 | 内容 |
|---|---|
| ドメイン | Production Control (所有: 生産管理) |
| 計算 | B サイトの Flink ジョブ |
| 入力 | 注文イベント (A のミラー)、生産実績、工程の進捗 |
| トピック | `dataproduct-delivery-performance` (キー `lineItemId`、後の値で上書き) |
| 履歴 | Iceberg `delivery_performance_history`、Trino の view `delivery_performance.lines` |

## 品質の条件

- 回答した納期がある明細だけを出す
- 良品の生産実績が届いた明細だけを出す
- 同じ `eventId` は 1 回だけ数える

## 限界

- 読み直せる過去分は、入力トピックの保持期間 (7 日) まで
- `processSeconds` は `工程=秒` をカンマで並べた文字列。並び順は決めていない
