"""check_onboarding.py (Topic オンボーディングの検査) のテスト。一時の git リポジトリに、正常な依頼と、欠陥を入れた依頼を作って確かめる。"""
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_onboarding as C  # noqa: E402

PRODUCT = """apiVersion: dataproduct.io/v1alpha1
kind: DataProduct
metadata:
  name: demo-x
  domain: sales
  owner: "group:team-a"
  tags: [kafka, topic-onboarding]
spec:
  purpose: "動作確認用 # これは文字列の中の # "
  visibility: internal-restricted
  inputs:
    - kind: kafka-topic
      site: B
      topic: "orders-in"
  outputs:
    - kind: kafka-topic
      topic: "dataproduct-demo-x"
      schema_compatibility: BACKWARD
  pii:
    contains_pii: unknown      # unknown のままではマージしない
  sla:
    freshness_seconds: 300
    availability_percent: 99.5
  existing_consumers:    # コメント
    - {name: "a", usage: "b, c"}
"""


def git(cwd, *a):
    subprocess.run(["git", *a], cwd=cwd, check=True, capture_output=True)


class T(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.TemporaryDirectory()
        root = Path(self.d.name)
        git(root, "init", "-q", "-b", "main", "origin")
        o = root / "origin"
        git(o, "config", "user.email", "a@b"); git(o, "config", "user.name", "t")
        (o / "README.md").write_text("x\n"); git(o, "add", "-A"); git(o, "commit", "-qm", "init")
        git(root, "clone", "-q", "origin", "branch")
        self.b = root / "branch"
        git(self.b, "config", "user.email", "a@b"); git(self.b, "config", "user.name", "t")
        git(self.b, "checkout", "-qb", "dataproduct/demo-x")
        self.p = self.b / "onboarding" / "demo-x"
        self.p.mkdir(parents=True)

    def tearDown(self): self.d.cleanup()

    def run_check(self, product=PRODUCT, extra=None, **kw):
        (self.p / "data-product.yaml").write_text(product)
        for rel, text in (extra or {}).items():
            f = self.b / rel; f.parent.mkdir(parents=True, exist_ok=True); f.write_text(text)
        git(self.b, "add", "-A"); git(self.b, "commit", "-q", "--allow-empty", "-m", "c")
        args = dict(name="demo-x", site="B", source_topic="orders-in", compat="BACKWARD"); args.update(kw)
        argv = ["--branch", str(self.b), "--name", args["name"], "--site", args["site"], "--source-topic", args["source_topic"], "--compat", args["compat"]]
        import io, contextlib
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = C.main(argv)
        return rc, json.loads(buf.getvalue().strip().splitlines()[-1])

    def levels(self, res): return {c["id"]: c["level"] for c in res["checks"]}

    def test_good_request_passes_with_human_decisions_as_warnings(self):
        rc, res = self.run_check()
        lv = self.levels(res)
        self.assertEqual(rc, 0, res)
        self.assertEqual((lv["scope"], lv["product_file"], lv["fields"], lv["sensitive"]), ("ok",) * 4)
        self.assertEqual(lv["pii"], "warn")            # 未確認の PII は、人が決める (止めない)
        self.assertEqual(lv["registry"], "warn")       # Registry の URL が無いときは、未確認

    def test_change_outside_request_directory_is_blocked(self):
        rc, res = self.run_check(extra={"dataproduct-evil/x.sql": "select 1;"})
        self.assertEqual(rc, 1); self.assertEqual(self.levels(res)["scope"], "ng")

    def test_request_mismatch_is_blocked(self):
        for kw in (dict(source_topic="other-topic"), dict(site="A"), dict(compat="FULL")):
            rc, res = self.run_check(**kw)
            self.assertEqual(self.levels(res)["fields"], "ng", kw)

    def test_bad_field_values_are_blocked(self):
        for old, new in (("internal-restricted", "public"), ('"dataproduct-demo-x"', '"demo-x"'), ('"group:team-a"', '"a b"')):
            rc, res = self.run_check(product=PRODUCT.replace(old, new))
            self.assertEqual(self.levels(res)["fields"], "ng", new)

    def test_secrets_and_personal_data_are_blocked(self):
        for text in ("password: hunter2", "contact: taro@example.com", "card 4111111111111111", "ghp_" + "a" * 30):
            rc, res = self.run_check(extra={"onboarding/demo-x/README.md": text})
            self.assertEqual(self.levels(res)["sensitive"], "ng", text)

    def test_missing_product_file(self):
        rc, res = self.run_check(product="")
        self.assertEqual(rc, 1)

    def test_yaml_subset_parser(self):
        d = C.parse_yaml(PRODUCT)
        self.assertEqual(d["spec"]["purpose"], "動作確認用 # これは文字列の中の # ")
        self.assertEqual(d["spec"]["existing_consumers"], [{"name": "a", "usage": "b, c"}])
        self.assertEqual(d["spec"]["sla"]["availability_percent"], 99.5)
        self.assertEqual(d["metadata"]["tags"], ["kafka", "topic-onboarding"])


class TestGenerated(T):
    """全項目コピーの配備物 (dataproduct-<名前>/ と sites/) の検査。main の生成器 (release/gen_deploy.py) の出力と、一致すること"""
    REPO = Path(__file__).resolve().parent.parent

    def make_product(self):
        sys.path.insert(0, str(self.REPO / "release"))
        import gen_deploy
        pd = self.b / "dataproduct" / "dataproduct-demo-x"
        for rel, text in (("schema/demo-x.avsc", '{"type":"record","name":"R","fields":[{"name":"id","type":"string"}]}\n'),
                          ("flink/demo-x-copy.sql", "SELECT 1;\n"), ("deploy/topics.yaml", "kind: KafkaTopic\n")):
            (pd / rel).parent.mkdir(parents=True, exist_ok=True); (pd / rel).write_text(text)
        for path, text in gen_deploy.generate("dataproduct-demo-x", ["bsite"], topics=True, root=self.b).items():
            path.parent.mkdir(parents=True, exist_ok=True); path.write_text(text)

    def run_with_main(self, **kw):
        (self.p / "data-product.yaml").write_text(PRODUCT)
        git(self.b, "add", "-A"); git(self.b, "commit", "-q", "--allow-empty", "-m", "c")
        import io, contextlib
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            C.main(["--branch", str(self.b), "--main", str(self.REPO), "--name", "demo-x", "--site", "B", "--source-topic", "orders-in", "--compat", "BACKWARD"])
        return {c["id"]: c for c in json.loads(buf.getvalue().strip().splitlines()[-1])["checks"]}

    def test_generated_files_match_generator(self):
        self.make_product()
        r = self.run_with_main()
        self.assertEqual(r["scope"]["level"], "ok"); self.assertEqual(r["generated"]["level"], "ok")

    def test_edited_generated_file_is_blocked(self):
        self.make_product()
        f = self.b / "dataproduct" / "dataproduct-demo-x" / "deploy" / "jobs.yaml"
        f.write_text(f.read_text() + "# 手で足した\n")
        self.assertEqual(self.run_with_main()["generated"]["level"], "ng")

    def test_missing_input_file_is_blocked(self):
        self.make_product()
        (self.b / "dataproduct" / "dataproduct-demo-x" / "deploy" / "topics.yaml").unlink()
        self.assertEqual(self.run_with_main()["generated"]["level"], "ng")

    def test_no_generated_product_is_a_warning(self):
        self.assertEqual(self.run_with_main()["generated"]["level"], "warn")

    def test_other_site_directory_is_outside_scope(self):
        self.make_product()
        (self.b / "sites" / "asite" / "demo-x").mkdir(parents=True)
        (self.b / "sites" / "asite" / "demo-x" / "kustomization.yaml").write_text("x: 1\n")
        self.assertEqual(self.run_with_main()["scope"]["level"], "ng")        # 依頼のサイト (B) 以外は、範囲外


class TestAlreadyMerged(T):
    def test_branch_already_merged_into_main_is_warning_not_blocked(self):
        (self.p / "data-product.yaml").write_text(PRODUCT)
        git(self.b, "add", "-A"); git(self.b, "commit", "-q", "-m", "c")
        o = Path(self.d.name) / "origin"; git(o, "fetch", "-q", str(self.b), "dataproduct/demo-x"); git(o, "merge", "-q", "--ff-only", "FETCH_HEAD")  # ブランチの先頭が、main に取り込み済み (Sync より先にマージした)
        import io, contextlib
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            C.main(["--branch", str(self.b), "--name", "demo-x", "--site", "B", "--source-topic", "orders-in", "--compat", "BACKWARD"])
        r = {c["id"]: c for c in json.loads(buf.getvalue().strip().splitlines()[-1])["checks"]}
        self.assertEqual(r["scope"]["level"], "warn"); self.assertIn("取り込まれて", r["scope"]["detail"])


class TestOnboardingTopics(unittest.TestCase):
    def test_declared_topics_are_collected(self):
        import check_dataproducts as D
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "onboarding" / "demo-x"; p.mkdir(parents=True)
            (p / "data-product.yaml").write_text(PRODUCT)
            (Path(d) / "onboarding" / "broken").mkdir(); (Path(d) / "onboarding" / "broken" / "data-product.yaml").write_text("::: not yaml\n  - [")
            ins, outs = D.onboarding_topics(d)
        self.assertEqual((ins, outs), ({"orders-in"}, {"dataproduct-demo-x"}))


if __name__ == "__main__":
    unittest.main()
