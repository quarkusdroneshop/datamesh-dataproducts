"""Flink の SQL が、イベント ID を、非決定的な関数 (UUID()) で作っていないことを、確かめる。
UUID() だと、ジョブの再起動で読み直したとき、同じイベントに別の ID が付き、重複を見分けられない
(B サイトの component_stock_events は、36 件が、約 112 倍 (4,047 行) に増えた)。"""
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def code_lines(path):
    for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        code = line.split("--", 1)[0]       # コメントは、見ない
        yield n, code


class TestDeterministicIds(unittest.TestCase):
    def test_no_uuid_in_flink_sql(self):
        bad = [f"{p.relative_to(ROOT)}:{n}" for p in sorted(ROOT.glob("dataproduct/dataproduct-*/flink/*.sql"))
               for n, c in code_lines(p) if re.search(r"\bUUID\s*\(", c, re.I)]
        self.assertEqual(bad, [], "UUID() で、イベント ID を作らない。入力の位置 (パーティション・オフセット) か、内容のハッシュから決める")

    def test_stock_events_id_comes_from_the_input_position(self):
        sql = (ROOT / "dataproduct/dataproduct-inventory-event/flink/component-stock-job.sql").read_text(encoding="utf-8")
        self.assertIn("kafka_partition INT METADATA FROM 'partition' VIRTUAL", sql)
        self.assertIn("kafka_offset    BIGINT METADATA FROM 'offset' VIRTUAL", sql)
        self.assertRegex(sql, r"CONCAT\('inventory-out-', CAST\(i\.kafka_partition AS STRING\), '-', CAST\(i\.kafka_offset AS STRING\)\)\s+AS eventId")


if __name__ == "__main__":
    unittest.main()
