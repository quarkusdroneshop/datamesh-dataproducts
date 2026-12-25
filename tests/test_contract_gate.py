import sys
import unittest
import urllib.error
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import dp_contract as K
import dp_gate as G


def fake(dp, contract):
    return lambda path: dp if path.startswith("dataProducts/") else contract


class TestContract(unittest.TestCase):
    def test_complete_contract_passes(self):
        self.assertEqual([], K.missing(fake({"id": "1", "owners": [{"name": "a"}]}, {"semantics": [{"name": "key-not-null"}]}), "x"))

    def test_owner_and_quality_are_required(self):
        out = K.missing(fake({"id": "1", "owners": []}, {"semantics": [{"name": "owner-is-set"}]}), "x")
        self.assertEqual(["所有者がありません", "品質条件がありません"], out)

    def test_unreachable_or_absent_fails(self):
        def gone(path):
            raise urllib.error.HTTPError(path, 404, "no", None, None)

        def down(path):
            raise OSError("down")

        self.assertIn("ありません", K.missing(gone, "x")[0])
        self.assertIn("確認できません", K.missing(down, "x")[0])

    def test_name_defaults_to_directory(self):
        self.assertEqual("order-events", K.om_name("/nonexistent", "dataproduct-order-events"))


class TestRemovalBlocks(unittest.TestCase):
    def test_field_removal_blocks_but_addition_does_not(self):
        def schema(*names):
            return {"type": "record", "name": "R", "fields": [{"name": n, "type": ["null", "string"], "default": None} for n in names]}
        removed = [G._change(s, "schema", "a.avsc", f"{p}: {m}") for s, p, m in G.avro_changes(schema("a", "b"), schema("a"))]
        added = [G._change(s, "schema", "a.avsc", f"{p}: {m}") for s, p, m in G.avro_changes(schema("a"), schema("a", "b"))]
        self.assertTrue(G.removals(removed))
        self.assertFalse(G.removals(added))


if __name__ == "__main__":
    unittest.main()
