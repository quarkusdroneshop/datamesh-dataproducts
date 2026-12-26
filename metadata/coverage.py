#!/usr/bin/env python3
"""カタログの充足率 (原則3の指標)。metadata/contracts の、項目が埋まっている契約を数える。

  python3 metadata/coverage.py                              # 表示だけ
  python3 metadata/coverage.py --products <products.json>   # データプロダクトの数との比較も出す
  python3 metadata/coverage.py --record                     # metadata/coverage.csv に、今日の値を残す (同じ日は上書き)
"""
import argparse
import csv
import datetime
import json
from pathlib import Path

ITEMS = {
    "terms": ("利用条件", lambda c: bool((c.get("termsOfUse") or {}).get("content"))),
    "policy": ("アクセス方針", lambda c: bool((c.get("security") or {}).get("policies"))),
    # タイムゾーンだけの SLA は、中身が無いと数える
    "sla": ("SLA", lambda c: bool(set(c.get("sla") or {}) - {"timezone"})),
}
# スキーマと品質の条件は数えない。OpenMetadata (1.13) は、データプロダクトの契約に持てない。
# 代わりに、データプロダクトに .avsc があるかを --products で数える。


def coverage(folder):
    """(契約の数, {項目: 埋まっている数})"""
    contracts = [json.loads(p.read_text(encoding="utf-8")) for p in sorted(Path(folder).glob("*.json"))]
    return len(contracts), {key: sum(filled(c) for c in contracts) for key, (_, filled) in ITEMS.items()}


# products.json の ID と、dataproduct/ のフォルダー名が違うもの
FOLDERS = {
    "sales-trends": "real-time-sales-trends",
    "lead-time-qdca10": "assembly-lead-time-qdca10",
    "lead-time-qdca10pro": "assembly-lead-time-qdca10pro",
    "component-stock": "inventory-event",
}


def with_schema(root, ids):
    """schema/*.avsc があるデータプロダクトの数。"""
    return sum(any((Path(root) / f"dataproduct-{FOLDERS.get(i, i)}" / "schema").glob("*.avsc")) for i in ids)


def record(path, date, total, counts, products, avsc):
    fields = ["date", "products", "contracts", *ITEMS, "avsc"]
    rows = []
    if path.exists():
        with path.open(newline="", encoding="utf-8") as f:
            rows = [r for r in csv.DictReader(f) if r["date"] != date]
    rows.append(dict(counts, avsc="" if avsc is None else avsc, date=date, contracts=total, products="" if products is None else products))
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(sorted(rows, key=lambda r: r["date"]))


def main():
    here = Path(__file__).parent
    args = argparse.ArgumentParser()
    args.add_argument("--products", help="datamesh-console の products.json")
    args.add_argument("--record", action="store_true")
    a = args.parse_args()
    total, counts = coverage(here / "contracts")
    if not total:
        raise SystemExit("契約がありません")
    products = avsc = None
    if a.products:
        ids = [p["id"] for p in json.loads(Path(a.products).read_text(encoding="utf-8"))["products"]]
        products, avsc = len(ids), with_schema(here.parent / "dataproduct", ids)
    print(f"契約 {total} 件" + (f" / データプロダクト {products} 件" if products is not None else ""))
    for key, (label, _) in ITEMS.items():
        print(f"  {label}: {counts[key]}/{total} ({round(100 * counts[key] / total)}%)")
    if avsc is not None:
        print(f"  スキーマのファイル: {avsc}/{products} ({round(100 * avsc / products)}%)")
    if a.record:
        record(here / "coverage.csv", datetime.date.today().isoformat(), total, counts, products, avsc)


if __name__ == "__main__":
    main()
