"""Flink の SQL に書いた avro-confluent.schema が、schema/ の .avsc と同じであること"""
import json
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


class InlineSchemaTest(unittest.TestCase):
    def test_inline_schema_matches_avsc(self):
        found = 0
        for sql in ROOT.glob("dataproduct/*/flink/*.sql"):
            for text in re.findall(r"'value\.avro-confluent\.schema'\s*=\s*'([^']*)'", sql.read_text(encoding="utf-8")):
                inline = json.loads(text)
                files = [json.loads(f.read_text(encoding="utf-8")) for f in ROOT.glob("dataproduct/*/schema/*.avsc")]
                self.assertIn(inline, files, f"{sql.name}: {inline['name']}")
                found += 1
        self.assertGreater(found, 0)

    def test_nullability_matches_table(self):
        """union (null 可) でない項目の列は NOT NULL か主キー。違うと Flink が「表のスキーマと合わない」で失敗する"""
        for sql in ROOT.glob("dataproduct/*/flink/*.sql"):
            body = sql.read_text(encoding="utf-8")
            for name, columns, options in re.findall(
                    r"CREATE (?:TEMPORARY )?TABLE\s+(\w+)\s*\((.*?)\)\s*WITH\s*\((.*?)\);", body, re.S):
                schema = re.search(r"'value\.avro-confluent\.schema'\s*=\s*'([^']*)'", options)
                if not schema or not re.search(rf"INSERT INTO\s+{name}\b", body):
                    continue
                keys = re.search(r"PRIMARY KEY\s*\(([^)]*)\)", columns)
                keys = [k.strip() for k in keys.group(1).split(",")] if keys else []
                for field in json.loads(schema.group(1))["fields"]:
                    column = re.search(rf"^\s*`?{field['name']}`?\s+.*$", columns, re.M)
                    if not column or isinstance(field["type"], list) or field["name"] in keys:
                        continue
                    self.assertIn("NOT NULL", column.group(0), f"{sql.name}: {name}.{field['name']}")

if __name__ == "__main__":
    unittest.main()
