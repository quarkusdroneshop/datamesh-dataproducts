"""リリース可否の判定 (dp_gate.py) のテスト。
  1. Avro・トピック・Iceberg・ビューの差の分類 (純粋な関数のテスト)
  2. 実際のデータプロダクトを複製して、git の版と比べる (変異テスト)"""
import shutil
import subprocess
import unittest

from test_check_dataproducts import Base, Tree  # noqa: F401
import dp_gate as G

REC = {"type": "record", "name": "R", "namespace": "x", "fields": [
    {"name": "id", "type": "string"},
    {"name": "qty", "type": "int"},
    {"name": "kind", "type": {"type": "enum", "name": "K", "symbols": ["A", "B"]}},
    {"name": "note", "type": ["null", "string"], "default": None},
    {"name": "line", "type": {"type": "record", "name": "L", "fields": [{"name": "item", "type": "string"}]}},
]}


def mut(fn):
    import copy
    d = copy.deepcopy(REC)
    fn(d)
    return d


def sev(changes):
    return sorted({c[0] for c in changes})


class TestAvroChanges(unittest.TestCase):
    def test_same(self):
        self.assertEqual(G.avro_changes(REC, mut(lambda d: None)), [])

    def test_optional_field_added_is_additive(self):
        c = G.avro_changes(REC, mut(lambda d: d["fields"].append({"name": "n2", "type": ["null", "string"], "default": None})))
        self.assertEqual(sev(c), ["additive"])

    def test_required_field_added_is_breaking(self):
        c = G.avro_changes(REC, mut(lambda d: d["fields"].append({"name": "n2", "type": "string"})))
        self.assertIn("breaking", sev(c))

    def test_field_removed_is_breaking(self):
        c = G.avro_changes(REC, mut(lambda d: d["fields"].pop(1)))
        self.assertTrue(any(x[0] == "breaking" and x[1] == "qty" for x in c), c)

    def test_type_change_even_widening_is_breaking(self):
        c = G.avro_changes(REC, mut(lambda d: d["fields"][1].update(type="long")))
        self.assertTrue(any(x[0] == "breaking" and x[1] == "qty" and "int" in x[2].lower() for x in c), c)

    def test_nested_field_removed(self):
        c = G.avro_changes(REC, mut(lambda d: d["fields"][4]["type"]["fields"].pop(0)))
        self.assertTrue(any(x[0] == "breaking" and x[1] == "line.item" for x in c), c)

    def test_became_nullable_is_breaking(self):
        c = G.avro_changes(REC, mut(lambda d: d["fields"][0].update(type=["null", "string"], default=None)))
        self.assertTrue(any(x[0] == "breaking" and "null" in x[2] for x in c), c)

    def test_enum_symbol_removed_is_breaking_added_is_notice(self):
        gone = G.avro_changes(REC, mut(lambda d: d["fields"][2]["type"].update(symbols=["A"])))
        self.assertIn("breaking", sev(gone))
        new = G.avro_changes(REC, mut(lambda d: d["fields"][2]["type"].update(symbols=["A", "B", "C"])))
        self.assertEqual(sev(new), ["notice"])


def iface(**kw):
    d = G._empty()
    d.update(kw)
    return d


class TestDiffProduct(unittest.TestCase):
    def test_new_and_deleted_product(self):
        self.assertEqual(G.diff_product("p", None, iface())[0]["severity"], "notice")
        self.assertEqual(G.diff_product("p", iface(), None)[0]["severity"], "breaking")

    def test_published_topic(self):
        a = iface(published={"t1": "s1", "t2": "s2"})
        b = iface(published={"t1": "s1-new", "t3": "s3"})
        ch = {(c["where"], c["severity"]) for c in G.diff_product("p", a, b)}
        self.assertEqual(ch, {("t1", "breaking"), ("t2", "breaking"), ("t3", "additive")})

    def test_iceberg_columns(self):
        a = iface(iceberg={"t": {"a": "INT", "b": "STRING"}})
        b = iface(iceberg={"t": {"a": "BIGINT", "c": "STRING"}})
        ch = {(c["where"], c["severity"]) for c in G.diff_product("p", a, b)}
        self.assertEqual(ch, {("t.a", "breaking"), ("t.b", "breaking"), ("t.c", "additive")})

    def test_view_change_needs_a_human(self):
        ch = G.diff_product("p", iface(views={"v": "CREATE VIEW v AS SELECT 1"}), iface(views={"v": "CREATE VIEW v AS SELECT 2"}))
        self.assertEqual([c["severity"] for c in ch], ["notice"])

    def test_impact_lists_consumers_in_other_products(self):
        changes = [G._change("breaking", "schema", "dataproduct-a/schema/x.avsc", "型が変わった", {"orders"}, "dataproduct-a/schema/x.avsc")]
        ifaces = {"dataproduct-b": iface(consumed={"orders": [("dataproduct-b/flink/j.sql", "orders_src")]}),
                  "dataproduct-a": iface(consumed={"orders": [("dataproduct-a/flink/j.sql", "self")]})}
        imp = G.impacted("dataproduct-a", changes, ifaces, {"dataproduct-a/schema/x.avsc": ["datamesh-console/schemas/x.avsc"]})
        kinds = [(i["kind"], i.get("product")) for i in imp]
        self.assertIn(("flink", "dataproduct-b"), kinds)
        self.assertNotIn(("flink", "dataproduct-a"), kinds, "自分自身は、影響を受ける側に入れない")
        self.assertIn("copy", [i["kind"] for i in imp])


class TestEvaluate(Base):
    def _git(self, *a):
        subprocess.run(["git", "-C", str(self.t.root), *a], check=True, capture_output=True,
                       env={"GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@t", "PATH": "/usr/bin:/bin:/usr/local/bin:/opt/homebrew/bin"})

    def setUp(self):
        super().setUp()
        if shutil.which("git") is None:
            self.skipTest("git が、ありません")
        self._git("init", "-q")
        self._git("add", ".")
        self._git("commit", "-q", "-m", "base")

    def gate(self):
        return G.evaluate(self.t.root, self.t.tmp, "HEAD", True)

    def level(self, r, product):
        return r["products"][product]["level"]

    C360 = "dataproduct-customer-360"
    COPY = "datamesh-console/schemas/dataproduct-customer-360.avsc"

    def edit_root(self, rel, old, new):
        p = self.t.root / rel
        text = p.read_text(encoding="utf-8")
        assert old in text, rel
        p.write_text(text.replace(old, new, 1), encoding="utf-8")

    def test_no_change(self):
        r = self.gate()
        self.assertEqual(r["decision"], "unchanged")
        self.assertTrue(r["release_ok"])
        self.assertEqual({v["level"] for v in r["products"].values()}, {"unchanged"})

    def test_job_logic_change_is_auto(self):
        self.t.edit(f"dataproduct/{self.C360}/flink/customer-360-job.sql", "WHERE eventType = 'ORDER_PLACED' AND lineItem.name IS NOT NULL AND lineItem.name <> ''",
                    "WHERE eventType = 'ORDER_PLACED' AND lineItem.name IS NOT NULL")
        r = self.gate()
        self.assertEqual(self.level(r, self.C360), "auto", r["products"][self.C360])
        self.assertEqual(r["decision"], "auto")
        self.assertTrue(r["release_ok"])
        self.assertEqual({v["level"] for k, v in r["products"].items() if k != self.C360}, {"unchanged"}, "他のプロダクトは、巻き込まない")

    def _add_optional(self, with_copy):
        add = lambda d: d["fields"].append({"name": "newOptional", "type": ["null", "string"], "default": None})  # noqa: E731
        self.t.edit_json(f"dataproduct/{self.C360}/schema/customer-360.avsc", add)
        if with_copy:
            if not (self.t.tmp / self.COPY).exists():
                self.skipTest("datamesh-console の複製が、ありません")
            self.t.edit_json(self.COPY, add)

    def test_optional_field_added_with_copy_updated_is_auto(self):
        self._add_optional(with_copy=True)
        r = self.gate()
        self.assertEqual(self.level(r, self.C360), "auto", r["products"][self.C360])
        self.assertTrue(any(c["severity"] == "additive" for c in r["products"][self.C360]["changes"]))

    def test_optional_field_added_but_copy_is_stale_is_blocked(self):
        """スキーマの複製 (datamesh-console) を直し忘れると、止まる (検査 G)"""
        if not (self.t.tmp / self.COPY).exists():
            self.skipTest("datamesh-console の複製が、ありません")
        self._add_optional(with_copy=False)
        r = self.gate()
        self.assertEqual(self.level(r, self.C360), "blocked")
        self.assertIn("[G]", r["products"][self.C360]["reasons"][0])

    def test_type_change_in_schema_needs_a_human_and_lists_impact(self):
        self.t.edit_json(f"dataproduct/{self.C360}/schema/customer-360.avsc", lambda d: d["fields"][2].update(type="string") if d["fields"][2]["type"] != "string" else d["fields"][3].update(type="string"))
        r = self.gate()
        p = r["products"][self.C360]
        self.assertTrue(any(c["severity"] == "breaking" and c["kind"] == "schema" for c in p["changes"]), p["changes"])
        self.assertIn(p["level"], ("manual", "blocked"))
        self.assertFalse(p["release_ok"])
        self.assertFalse(r["release_ok"])

    def test_enum_symbol_added_is_manual(self):
        def f(d):
            for fld in d["fields"]:
                t = fld["type"]
                if isinstance(t, dict) and t.get("type") == "enum":
                    t["symbols"].append("ZZZ_NEW")
                    return
            raise AssertionError("enum が、ありません")
        import json
        from pathlib import Path
        for p in Path(self.t.root).glob("dataproduct/dataproduct-*/schema/*.avsc"):
            d = json.loads(p.read_text(encoding="utf-8"))
            try:
                f(d)
            except AssertionError:
                continue
            p.write_text(json.dumps(d, ensure_ascii=False, indent=2), encoding="utf-8")
            product = p.relative_to(self.t.root).parts[1]
            break
        else:
            self.skipTest("enum を持つスキーマが、ありません")
        r = self.gate()
        self.assertIn(self.level(r, product), ("manual", "blocked"), r["products"][product])
        self.assertFalse(r["release_ok"])

    def test_checker_error_blocks_only_that_product(self):
        self.t.edit(f"dataproduct/{self.C360}/flink/customer-360-job.sql", "${KAFKA_BOOTSTRAP_URLS}", "${KAFKA_URL}")
        r = self.gate()
        self.assertEqual(self.level(r, self.C360), "blocked")
        self.assertEqual(r["decision"], "blocked")
        self.assertIn("検査のエラー", r["products"][self.C360]["reasons"][0])

    def test_deploy_change_needs_a_human(self):
        self.edit_root("sites/asite/order-events/kustomization.yaml", "ORDERS_IN_TOPIC=orders-in", "ORDERS_IN_TOPIC=orders-in2")
        r = self.gate()
        self.assertEqual(self.level(r, "dataproduct-order-events"), "manual")
        self.assertEqual(r["hold"], ["datamesh-order-events"])

    def test_release_scripts_change_holds_every_deployed_product(self):
        # ArgoCD 化していないプロダクトを、作る (今のリポジトリは、全プロダクトが ArgoCD 化済みなので、customer-360 の配備物を消す)
        shutil.rmtree(self.t.root / "dataproduct" / self.C360 / "deploy")
        (self.t.root / "dataproduct" / self.C360 / "kustomization.yaml").unlink()
        shutil.rmtree(self.t.root / "sites/bsite/customer-360")
        self._git("add", "-A")
        self._git("commit", "-q", "-m", "customer-360 を、ArgoCD 化していない状態にする")
        self.edit_root("release/base/scripts/flink_submit.sh", "set -e", "set -e\n# 変更")
        r = self.gate()
        self.assertEqual(self.level(r, "dataproduct-order-events"), "manual")
        self.assertEqual(self.level(r, self.C360), "unchanged", "ArgoCD 化していないプロダクトは、巻き込まない")

    # ---- サイトを指定したとき (--site): そのサイトに配備するプロダクトだけが、判定と、止める条件の対象 ----
    def site_gate(self, site):
        return G.evaluate(self.t.root, self.t.tmp, "HEAD", True, site)

    def add_bsite(self):
        shutil.copytree(self.t.root / "sites/asite/order-events", self.t.root / "sites/bsite/order-events")

    def test_site_ignores_errors_of_products_not_in_that_site(self):
        self.t.edit(f"dataproduct/{self.C360}/flink/customer-360-job.sql", "${KAFKA_BOOTSTRAP_URLS}", "${KAFKA_URL}")
        r = self.site_gate("asite")
        self.assertNotIn(self.C360, r["products"], "A サイトに配備していないプロダクトは、判定に入れない")
        self.assertIn(self.C360, r["other_site_products"])
        self.assertEqual(r["decision"], "unchanged")
        self.assertEqual(self.gate()["decision"], "blocked", "サイトを指定しなければ、今までどおり、止める")

    def test_site_still_blocks_on_its_own_product(self):
        self.t.edit("dataproduct/dataproduct-order-events/flink/orders-events-job.sql", "${KAFKA_BOOTSTRAP_URLS}", "${KAFKA_URL}")
        r = self.site_gate("asite")
        self.assertEqual(self.level(r, "dataproduct-order-events"), "blocked")

    def test_site_without_products_is_unchanged(self):
        self.edit_root("sites/asite/order-events/kustomization.yaml", "ORDERS_IN_TOPIC=orders-in", "ORDERS_IN_TOPIC=orders-in2")
        r = self.site_gate("zsite")      # 配備しているプロダクトがない、サイト
        self.assertEqual(r["products"], {})
        self.assertEqual(r["decision"], "unchanged")
        self.assertEqual(r["hold"], [])

    def test_other_site_values_do_not_affect_this_site(self):
        self.add_bsite()
        self._git("add", ".")
        self._git("commit", "-q", "-m", "bsite")
        self.edit_root("sites/bsite/order-events/kustomization.yaml", "ORDERS_IN_TOPIC=orders-in", "ORDERS_IN_TOPIC=orders-in2")
        a = self.site_gate("asite")
        self.assertEqual(self.level(a, "dataproduct-order-events"), "unchanged")
        self.assertEqual(a["hold"], [])
        b = self.site_gate("bsite")
        self.assertEqual(self.level(b, "dataproduct-order-events"), "manual")
        self.assertEqual(b["hold"], ["datamesh-order-events"])
        self.assertEqual(self.gate()["hold"], ["datamesh-order-events"], "サイトを指定しないと、B だけの変更でも、A のプロダクトまで止まる (今までの動き)。名前は、サイトが違っても同じ")

    def test_site_applications_only_that_site(self):
        self.add_bsite()
        self.edit_root("dataproduct/dataproduct-order-events/flink/orders-events-job.sql", "SET 'pipeline.name'", "-- c\nSET 'pipeline.name'")
        self.assertEqual(self.site_gate("asite")["products"]["dataproduct-order-events"]["applications"], ["datamesh-order-events"])

    def test_blocks_site_rules(self):
        keep = {"dataproduct-order-events"}
        self.assertTrue(G.blocks_site("dataproduct-order-events/flink/x.sql", keep))
        self.assertFalse(G.blocks_site("dataproduct-customer-360/flink/x.sql", keep))
        for common in ("topics", "iceberg/", "git", "release/base/x", "sites/asite/x", "datamesh-console/schemas/x.avsc"):
            self.assertTrue(G.blocks_site(common, keep), common)

    def test_cli_exit_code_follows_the_site(self):
        import sys
        def run(*extra):
            return subprocess.run([sys.executable, "-I", str(__import__("pathlib").Path(G.__file__).parent / "check_dataproducts.py"),
                                   "--root", str(self.t.root), "--repo-root", str(self.t.tmp), "--strict", *extra],
                                  capture_output=True, text=True)
        self.t.edit(f"dataproduct/{self.C360}/flink/customer-360-job.sql", "${KAFKA_BOOTSTRAP_URLS}", "${KAFKA_URL}")
        self.assertEqual(run().returncode, 1)
        r = run("--site", "asite")
        self.assertEqual(r.returncode, 0, r.stdout[-400:])
        self.assertIn("別のサイトのプロダクトのエラー (止めない)", r.stdout)
        self.assertEqual(run("--site", "asite").stdout.count("止める条件のエラー 0 件"), 1)

    def test_unknown_base_is_an_error(self):
        with self.assertRaises(G.GateError):
            G.evaluate(self.t.root, self.t.tmp, "no-such-ref", True)


class TestCli(Base):
    def test_gate_failure_is_blocked_not_a_crash(self):
        import subprocess as sp
        import sys
        from pathlib import Path
        out = Path(self.t.tmp) / "gate"
        r = sp.run([sys.executable, "-I", str(Path(G.__file__).parent / "check_dataproducts.py"), "--root", str(self.t.root),
                    "--repo-root", str(self.t.tmp), "--base", "no-such-ref", "--release-gate", str(out)], capture_output=True, text=True, cwd=str(self.t.tmp))
        self.assertEqual((out / "release-decision").read_text(encoding="utf-8"), "blocked", r.stdout + r.stderr)
        self.assertIn("blocked", r.stdout)


if __name__ == "__main__":
    unittest.main()
