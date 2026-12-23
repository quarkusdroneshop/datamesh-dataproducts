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
                files = [json.loads(f.read_text(encoding="utf-8")) for f in (sql.parent.parent / "schema").glob("*.avsc")]
                self.assertIn(inline, files, f"{sql.name}: {inline['name']}")
                found += 1
        self.assertGreater(found, 0)


if __name__ == "__main__":
    unittest.main()
