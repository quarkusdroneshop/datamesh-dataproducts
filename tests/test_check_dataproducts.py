#!/usr/bin/env python3
"""検査 (check_dataproducts.py / dp_types.py) 自体のテスト。標準ライブラリだけで動く。

実行:  python3 -m unittest discover -s tests -v      (datamesh-dataproducts/ で)

やること:
  1. 実際のデータプロダクトを、一時のディレクトリに複製する
  2. 欠陥を 1 つずつ入れて、検査が、狙った内容のエラーで、止めることを確かめる (変異テスト)
  3. 何も入れない状態は、エラーも警告も、0 件で通ることを確かめる (誤検出が無いこと)

検査を直したら、このテストが通ること。欠陥を検出できなくなる直しは、ここで、止まる。
"""
import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import check_dataproducts as C  # noqa: E402
import dp_types as T  # noqa: E402

ROOT = HERE.parent  # datamesh-dataproducts/
REPO = ROOT.parent  # 複製 (datamesh-console・アプリ) を探す、上位のディレクトリ
COPY_SOURCES = ["datamesh-console/schemas", "quarkusdroneshop-homeoffice/src/main/resources/avro"]


def _ignore(_d, names):
    return [n for n in names if n in (".git", "__pycache__", "node_modules", "target")]


class Tree:
    """検査の対象を、一時のディレクトリに複製して、欠陥を入れる"""

    def __init__(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dpcheck-"))
        shutil.copytree(ROOT, self.tmp / "datamesh-dataproducts", ignore=_ignore)
        for src in COPY_SOURCES:
            if (REPO / src).exists():
                shutil.copytree(REPO / src, self.tmp / src, ignore=_ignore)
        self.root = self.tmp / "datamesh-dataproducts"

    def close(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def edit(self, rel, old, new, count=1):
        p = self.tmp / rel if rel.split("/")[0] != "datamesh-dataproducts" and not rel.startswith(("dataproduct-", "dataproduct/")) else self.root / rel
        text = p.read_text(encoding="utf-8")
        assert old in text, f"{rel} に、変更の目印 {old!r} が、ありません (テストの目印を直す)"
        p.write_text(text.replace(old, new, count), encoding="utf-8")

    def edit_json(self, rel, fn):
        p = self.tmp / rel if rel.startswith(("datamesh-console", "quarkusdroneshop-")) else self.root / rel
        d = json.loads(p.read_text(encoding="utf-8"))
        fn(d)
        p.write_text(json.dumps(d, ensure_ascii=False, indent=2), encoding="utf-8")

    def run(self, base=None):
        lines = []
        e, w = C.run(self.root, self.tmp, base, False, out=lines.append)
        return e, w, "\n".join(lines)


class Base(unittest.TestCase):
    def setUp(self):
        self.t = Tree()
        self.addCleanup(self.t.close)

    def assertDetects(self, expect, mutate):
        mutate(self.t)
        e, _, out = self.t.run()
        self.assertGreater(e, 0, f"欠陥を入れたのに、エラー 0 件でした:\n{out}")
        self.assertIn(expect, out, f"期待した指摘 {expect!r} が、出力にありません:\n{out}")


class TestBaseline(Base):
    def test_clean(self):
        e, w, out = self.t.run()
        self.assertEqual((e, w), (0, 0), out)


# ───────── 既存の検査 (A〜F) ─────────
class TestExisting(Base):
    def test_avro_missing_default(self):
        def m(t):
            t.edit_json("dataproduct/dataproduct-customer-360/schema/customer-360.avsc",
                        lambda d: [f.pop("default") for f in d["fields"] if f["name"] == "lastLocation"])
        self.assertDetects("default がありません", m)

    def test_sql_unbalanced_paren(self):
        self.assertDetects("かっこの数が合いません", lambda t: t.edit(
            "dataproduct/dataproduct-customer-360/flink/customer-360-job.sql", "INTERVAL '30' SECOND\n) WITH", "INTERVAL '30' SECOND\n WITH"))

    def test_unknown_variable(self):
        self.assertDetects("未知の変数", lambda t: t.edit(
            "dataproduct/dataproduct-customer-360/flink/customer-360-job.sql", "${KAFKA_BOOTSTRAP_URLS}", "${KAFKA_BOOTSTRAP_URL}"))

    def test_from_undefined_table(self):
        self.assertDetects("CREATE TABLE されていません", lambda t: t.edit(
            "dataproduct/dataproduct-customer-360/flink/customer-360-job.sql", "FROM order_events_src\nWHERE", "FROM order_events_srcx\nWHERE"))

    def test_sink_column_typo(self):
        self.assertDetects("に無い列があります", lambda t: t.edit(
            "dataproduct/dataproduct-customer-360/flink/customer-360-job.sql", "    lastOrderAt     TIMESTAMP(3),", "    lastOrderAtt    TIMESTAMP(3),"))

    def test_trino_view_column(self):
        self.assertDetects("ビューの列", lambda t: t.edit(
            "dataproduct/dataproduct-customer-360/iceberg/customer-360-tables.sql", "    customer_name     VARCHAR,", "    customer_nme      VARCHAR,"))


# ───────── H. 型 ─────────
class TestTypes(Base):
    def test_bigint_vs_int(self):
        self.assertDetects("型が違います", lambda t: t.edit(
            "dataproduct/dataproduct-customer-360/flink/customer-360-job.sql", "    totalOrders     BIGINT NOT NULL,", "    totalOrders     INT NOT NULL,"))

    def test_decimal_scale(self):
        self.assertDetects("DECIMAL の桁が違います", lambda t: t.edit(
            "dataproduct/dataproduct-customer-360/flink/customer-360-job.sql", "price DECIMAL(10,2)", "price DECIMAL(12,2)"))

    def test_timestamp_precision(self):
        self.assertDetects("時刻の精度が違います", lambda t: t.edit(
            "dataproduct/dataproduct-customer-360/flink/customer-360-job.sql", "    lastOrderAt     TIMESTAMP(3),", "    lastOrderAt     TIMESTAMP(6),"))

    def test_source_may_omit_row_field(self):
        """読む側の ROW は、Avro より項目が少なくてよい (実際に稼働している)。誤検出しないこと"""
        e, w, out = self.t.run()
        self.assertEqual((e, w), (0, 0), out)
        self.assertNotIn("madeBy", out)


# ───────── L. Flink ジョブの名前 ─────────
class TestJobNames(Base):
    P = "dataproduct/dataproduct-customer-360/flink/customer-360-job.sql"

    def test_missing_name(self):
        self.assertDetects("pipeline.name' = '<プロダクト>", lambda t: t.edit(
            self.P, "SET 'pipeline.name' = 'customer-360/history-to-iceberg';\n", ""))

    def test_duplicate_name(self):
        self.assertDetects("重複しています", lambda t: t.edit(
            self.P, "'customer-360/history-to-iceberg'", "'customer-360/current-profile'"))

    def test_auto_name_rejected(self):
        self.assertDetects("自動の名前", lambda t: t.edit(
            self.P, "'customer-360/current-profile'", "'insert-into_default_catalog.default_database.customer_360'"))

    def test_bad_characters(self):
        self.assertDetects("小文字・数字", lambda t: t.edit(
            self.P, "'customer-360/current-profile'", "'Customer 360'"))

    def test_job_units(self):
        import check_dataproducts as c
        sql = ("SET 'pipeline.name' = 'a/x';\nINSERT INTO t SELECT 1;\n"
               "SET 'pipeline.name' = 'a/y';\nBEGIN STATEMENT SET;\nINSERT INTO u SELECT 1;\nINSERT INTO v SELECT 1;\nEND;\n"
               "-- INSERT INTO ignored SELECT 1;\nINSERT INTO w SELECT 1;\n")
        self.assertEqual([n for _, n in c.job_units(sql)], ["a/x", "a/y", None])


# ───────── I. INSERT ─────────
class TestInsert(Base):
    def test_arity(self):
        self.assertDetects("SELECT の列が", lambda t: t.edit(
            "dataproduct/dataproduct-customer-360/flink/customer-360-job.sql", "    orderId         AS order_id,\n    eventTimestamp  AS event_timestamp\nFROM", "    orderId         AS order_id\nFROM"))

    def test_unknown_source_column(self):
        self.assertDetects("読み込み元の表", lambda t: t.edit(
            "dataproduct/dataproduct-customer-360/flink/customer-360-job.sql", "loyaltyMemberId AS loyalty_member_id,", "loyaltyMemberIdd AS loyalty_member_id,"))

    def test_insert_type(self):
        self.assertDetects("型が違います", lambda t: t.edit(
            "dataproduct/dataproduct-real-time-sales-trends/flink/sales-trends-job.sql",
            "CAST(COUNT(*) AS BIGINT)                   AS order_count,", "CAST(COUNT(*) AS STRING)                   AS order_count,"))


# ───────── J. トピック ─────────
class TestTopics(Base):
    def test_unwritten_topic(self):
        self.assertDetects("書くものがありません", lambda t: t.edit(
            "dataproduct/dataproduct-inventory-event/flink/component-stock-job.sql", "'topic' = 'inventory-out',", "'topic' = 'inventory-outt',"))

    def test_subject_mismatch(self):
        self.assertDetects("subject が、表によって違います", lambda t: t.edit(
            "dataproduct/dataproduct-customer-360/flink/customer-360-job.sql", "'value.avro-confluent.subject' = 'order-events-value'",
            "'value.avro-confluent.subject' = 'order-event-value'"))


# ───────── G. 複製 ─────────
class TestCopies(Base):
    def test_console_copy_drift(self):
        if not (REPO / "datamesh-console/schemas").exists():
            self.skipTest("datamesh-console が、ありません")

        def m(t):
            t.edit_json("datamesh-console/schemas/dataproduct-customer-360.avsc",
                        lambda d: [f.update(type="string") for f in d["fields"] if f["name"] == "totalOrders"])
        self.assertDetects("と、内容が違います", m)

    def test_flink_generated_copy(self):
        if not (REPO / "quarkusdroneshop-homeoffice/src/main/resources/avro/orders-event.avsc").exists():
            self.skipTest("homeoffice の avsc が、ありません")

        def m(t):
            t.edit_json("quarkusdroneshop-homeoffice/src/main/resources/avro/orders-event.avsc",
                        lambda d: d["fields"].pop(0))
        self.assertDetects("項目の構成が違います", m)


# ───────── K. スキーマ進化 (git が必要) ─────────
class TestEvolution(Base):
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

    def test_unknown_base_is_reported_not_silent(self):
        """比べる版が無いとき、黙って『変更なし』にしない (警告を出す)"""
        _, w, out = self.t.run(base="no-such-ref")
        self.assertGreater(w, 0, out)
        self.assertIn("比較元の版", out)

    def test_git_env_trusts_the_directory_without_writing_config(self):
        env = C.git_env()
        n = int(env["GIT_CONFIG_COUNT"])
        self.assertEqual(env[f"GIT_CONFIG_KEY_{n - 1}"], "safe.directory")
        self.assertEqual(env[f"GIT_CONFIG_VALUE_{n - 1}"], "*")

    def test_required_field_added(self):
        def m(t):
            t.edit_json("dataproduct/dataproduct-customer-360/schema/customer-360.avsc",
                        lambda d: d["fields"].append({"name": "newRequired", "type": "string"}))
        m(self.t)
        e, _, out = self.t.run(base="HEAD")
        self.assertGreater(e, 0, out)
        self.assertIn("後方互換ではありません", out)
        self.assertIn("default がありません", out)

    def test_optional_field_added_is_ok(self):
        self.t.edit_json("dataproduct/dataproduct-customer-360/schema/customer-360.avsc",
                         lambda d: d["fields"].append({"name": "newOptional", "type": ["null", "string"], "default": None}))
        _, _, out = self.t.run(base="HEAD")
        self.assertNotIn("後方互換ではありません", out)

    def test_type_change(self):
        self.t.edit_json("dataproduct/dataproduct-customer-360/schema/customer-360.avsc",
                         lambda d: [f.update(type="string") for f in d["fields"] if f["name"] == "totalOrders"])
        e, _, out = self.t.run(base="HEAD")
        self.assertGreater(e, 0, out)
        self.assertIn("型が変わっています", out)


# ───────── HTML のレポート ─────────
class TestReport(Base):
    def test_report_ok(self):
        out = self.t.tmp / "report"
        C.run(self.t.root, self.t.tmp, None, False, out=lambda *_: None, html_dir=out)
        page = (out / "index.html").read_text(encoding="utf-8")
        self.assertIn("OK — 問題は検出されていません", page)
        self.assertIn("dataproduct-customer-360", page)

    def test_report_lists_errors(self):
        self.t.edit("dataproduct/dataproduct-customer-360/flink/customer-360-job.sql", "    totalOrders     BIGINT NOT NULL,", "    totalOrders     INT NOT NULL,")
        out = self.t.tmp / "report"
        log = self.t.tmp / "self-test.log"
        log.write_text("Ran 3 tests in 0.1s\n\nOK\n", encoding="utf-8")
        e, _ = C.run(self.t.root, self.t.tmp, None, False, out=lambda *_: None, html_dir=out, self_test_log=log)
        self.assertGreater(e, 0)
        page = (out / "index.html").read_text(encoding="utf-8")
        self.assertIn("NG — 問題があります", page)
        self.assertIn("型が違います", page)
        self.assertIn("検査自体のテスト", page)

    def test_report_escapes_html(self):
        import dp_report
        out = self.t.tmp / "report2"
        dp_report.write_html(out, records=[("error", "A", "x/<b>.sql", "<script>alert(1)</script>")], categories={"A": "t"},
                             checked={"A": 1}, root=self.t.root)
        page = (out / "index.html").read_text(encoding="utf-8")
        self.assertNotIn("<script>alert(1)</script>", page)
        self.assertIn("&lt;script&gt;", page)


# ───────── dp_types の単体テスト ─────────
class TestTypeParser(unittest.TestCase):
    def test_parse(self):
        self.assertEqual(T.parse_type("STRING"), ("STRING",))
        self.assertEqual(T.parse_type("varchar(10)", "trino"), ("STRING",))
        self.assertEqual(T.parse_type("DECIMAL(12, 2)"), ("DECIMAL", 12, 2))
        self.assertEqual(T.parse_type("TIMESTAMP(3) WITH LOCAL TIME ZONE"), ("TIMESTAMP_LTZ", 3))
        self.assertEqual(T.parse_type("TIMESTAMP", "flink"), ("TIMESTAMP", 6))
        self.assertEqual(T.parse_type("TIMESTAMP", "trino"), ("TIMESTAMP", 3))
        self.assertEqual(T.parse_type("ROW<a STRING, b ARRAY<BIGINT>>"),
                         ("ROW", (("a", ("STRING",)), ("b", ("ARRAY", ("BIGINT",))))))
        self.assertIsNone(T.parse_type("ROW<a"))

    def test_diff(self):
        self.assertEqual(T.type_diff(("BIGINT",), ("BIGINT",)), [])
        self.assertEqual(T.type_diff(("TIMESTAMP_ANY", 3), ("TIMESTAMP", 3)), [])
        self.assertEqual(T.type_diff(("TIMESTAMP_ANY", 3), ("TIMESTAMP_LTZ", 3)), [])
        self.assertEqual(T.type_diff(("ENUM", ("A",)), ("STRING",)), [])
        self.assertEqual(T.type_diff(("TIMESTAMP_ANY", 3), ("TIMESTAMP", 6))[0][0], "error")
        self.assertEqual(T.type_diff(("TIMESTAMP", 3), ("TIMESTAMP", 6), ts_precision_is_error=False)[0][0], "warn")
        a = T.parse_type("ROW<x STRING, y STRING>")
        b = T.parse_type("ROW<x STRING>")
        self.assertTrue(T.type_diff(a, b))
        self.assertEqual(T.type_diff(a, b, a_extra_ok=True), [])
        self.assertTrue(T.type_diff(b, a, a_extra_ok=True))  # 逆 (読む側にだけ項目がある) は、許さない


class TestAvroCompat(unittest.TestCase):
    OLD = {"type": "record", "name": "R", "fields": [{"name": "a", "type": "string"}, {"name": "n", "type": "int"}]}

    def rec(self, fields):
        return {"type": "record", "name": "R", "fields": fields}

    def test_ok_cases(self):
        self.assertEqual(T.avro_compat(self.OLD, self.OLD), [])
        new = self.rec([{"name": "a", "type": "string"}, {"name": "n", "type": "long"}])  # int → long は、昇格
        self.assertEqual(T.avro_compat(new, self.OLD), [])
        new = self.rec([{"name": "a", "type": "string"}])  # 項目の削除は、reader が読めればよい
        self.assertEqual(T.avro_compat(new, self.OLD), [])
        new = self.rec([{"name": "a", "type": "string"}, {"name": "n", "type": "int"}, {"name": "c", "type": ["null", "string"], "default": None}])
        self.assertEqual(T.avro_compat(new, self.OLD), [])

    def test_breaking(self):
        new = self.rec([{"name": "a", "type": "string"}, {"name": "n", "type": "int"}, {"name": "c", "type": "string"}])
        self.assertTrue(any("default" in p for p in T.avro_compat(new, self.OLD)))
        new = self.rec([{"name": "a", "type": "string"}, {"name": "n", "type": "string"}])
        self.assertTrue(any("型が変わっています" in p for p in T.avro_compat(new, self.OLD)))
        new = self.rec([{"name": "a", "type": "string"}, {"name": "n", "type": "int"}])
        new["name"] = "Other"
        self.assertTrue(any("record 名" in p for p in T.avro_compat(new, self.OLD)))

    def test_enum_symbol_removed(self):
        old = self.rec([{"name": "e", "type": {"type": "enum", "name": "E", "symbols": ["A", "B"]}}])
        new = self.rec([{"name": "e", "type": {"type": "enum", "name": "E", "symbols": ["A"]}}])
        self.assertTrue(T.avro_compat(new, old))
        new["fields"][0]["type"]["default"] = "A"
        self.assertEqual(T.avro_compat(new, old), [])

    def test_union_widening(self):
        old = self.rec([{"name": "u", "type": ["null", "string"], "default": None}])
        new = self.rec([{"name": "u", "type": ["null", "string", "int"], "default": None}])
        self.assertEqual(T.avro_compat(new, old), [])  # reader の union が広がるのは、読める
        self.assertTrue(T.avro_compat(old, new))  # writer に int があるのに、reader が読めない


if __name__ == "__main__":
    unittest.main()
