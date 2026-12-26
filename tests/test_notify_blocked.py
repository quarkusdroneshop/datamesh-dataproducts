import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import notify_blocked as n


class NotifyBlocked(unittest.TestCase):
    def test_only_blocked_products_become_events(self):
        result = {"products": {"dataproduct-a": {"level": "blocked", "reasons": ["列の名前の変更"]},
                               "dataproduct-b": {"level": "manual", "reasons": []}}}
        events = n.events(result, "run-1")
        self.assertEqual([e["dataProduct"] for e in events], ["dataproduct-a"])
        self.assertEqual(events[0]["artifactRef"], "pipelinerun:run-1")

    def test_url_is_derived_from_the_api_change_endpoint(self):
        self.assertEqual(n.feedback_url("http://c/api/watch/api-change"), "http://c/api/watch/feedback")
        self.assertEqual(n.feedback_url(""), "")
        self.assertEqual(n.main(["x", "/nonexistent"]), 0)


if __name__ == "__main__":
    unittest.main()
