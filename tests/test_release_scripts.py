"""ArgoCD の Sync フックで使うスクリプト (release/base/scripts) の、テスト。
本物の Flink / Apicurio / Keycloak の代わりに、手元の偽のサーバーを立てて、動きを確かめる。"""
import importlib.util
import json
import os
import re
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCRIPTS = ROOT / "release" / "base" / "scripts"


def load(name):
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / f"{name}.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


class Server:
    """handler(method, path, body) -> (status, dict) を返す、偽のサーバー"""
    def __init__(self, handler):
        outer = self

        class H(BaseHTTPRequestHandler):
            def _do(self, method):
                n = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(n) if n else b""
                outer.calls.append((method, self.path))
                status, payload = handler(method, self.path, raw, self.headers)
                data = json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self): self._do("GET")      # noqa: E704
            def do_POST(self): self._do("POST")    # noqa: E704
            def do_PATCH(self): self._do("PATCH")  # noqa: E704
            def log_message(self, *a): pass        # noqa: E704

        self.calls = []
        self.httpd = HTTPServer(("127.0.0.1", 0), H)
        self.url = f"http://127.0.0.1:{self.httpd.server_port}"
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()


SQL = """SET 'pipeline.name' = 'p/a';
INSERT INTO t SELECT 1;
SET 'pipeline.name' = 'p/b';
BEGIN STATEMENT SET;
INSERT INTO u SELECT 1;
INSERT INTO v SELECT 1;
END;
"""


class TestFlinkReplace(unittest.TestCase):
    def setUp(self):
        self.fr = load("flink_replace")
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.sql_in, self.sql_out = Path(self.tmp.name) / "in.sql", Path(self.tmp.name) / "out.sql"
        self.sql_in.write_text(SQL, encoding="utf-8")

    def run_main(self, srv, **env):
        e = {"FLINK_REST": srv.url, "SQL_IN": str(self.sql_in), "SQL_OUT": str(self.sql_out), "TIMEOUT": "5"}
        e.update(env)
        old = {k: os.environ.get(k) for k in e}
        os.environ.update(e)
        try:
            return self.fr.main()
        finally:
            for k, v in old.items():
                os.environ.pop(k, None) if v is None else os.environ.__setitem__(k, v)

    def flink(self, jobs):
        state = {"jobs": list(jobs), "stopped": []}

        def h(method, path, body, headers):
            if path == "/jobs/overview":
                return 200, {"jobs": state["jobs"]}
            m = re.match(r"/jobs/(\w+)/stop", path)
            if m and method == "POST":
                state["stopped"].append((m.group(1), json.loads(body)))
                return 202, {"request-id": "t1"}
            m = re.match(r"/jobs/(\w+)/savepoints/t1", path)
            if m:
                return 200, {"status": {"id": "COMPLETED"}, "operation": {"location": f"s3://sp/{m.group(1)}"}}
            m = re.match(r"/jobs/(\w+)\?mode=cancel", path)
            if m and method == "PATCH":
                state["stopped"].append((m.group(1), "cancel"))
                return 202, {}
            m = re.match(r"/jobs/(\w+)$", path)
            if m:
                return 200, {"state": "CANCELED"}
            return 404, {}
        srv = Server(h)
        self.addCleanup(srv.close)
        return srv, state

    def test_job_names(self):
        self.assertEqual(self.fr.job_names(SQL), ["p/a", "p/b"])
        with self.assertRaises(ValueError):
            self.fr.job_names("INSERT INTO t SELECT 1;")
        with self.assertRaises(ValueError):
            self.fr.job_names("SET 'pipeline.name' = 'x';\nINSERT INTO t SELECT 1;\nSET 'pipeline.name' = 'x';\nINSERT INTO u SELECT 1;")

    def test_stops_same_name_with_savepoint_and_renders(self):
        srv, st = self.flink([{"jid": "j1", "name": "p/a", "state": "RUNNING"}, {"jid": "j2", "name": "other/z", "state": "RUNNING"}])
        self.assertEqual(self.run_main(srv), 0)
        self.assertEqual([s[0] for s in st["stopped"]], ["j1"], "同名のジョブだけを止める (他のプロダクトのジョブは、止めない)")
        self.assertEqual(st["stopped"][0][1]["targetDirectory"], "s3://dataproducts/flink-savepoints")
        out = self.sql_out.read_text(encoding="utf-8")
        self.assertIn("SET 'execution.savepoint.path' = 's3://sp/j1';\nSET 'pipeline.name' = 'p/a';", out)
        self.assertIn("RESET 'execution.savepoint.path';\nSET 'pipeline.name' = 'p/b';", out)

    def test_duplicate_running_jobs_stop_nothing(self):
        srv, st = self.flink([{"jid": "j1", "name": "p/a", "state": "RUNNING"}, {"jid": "j9", "name": "p/a", "state": "RUNNING"}])
        self.assertEqual(self.run_main(srv), 1)
        self.assertEqual(st["stopped"], [], "どれを止めるか決められないときは、何も止めない")
        self.assertFalse(self.sql_out.exists())

    def test_no_running_jobs_first_deploy(self):
        srv, st = self.flink([])
        self.assertEqual(self.run_main(srv), 0)
        self.assertEqual(st["stopped"], [])
        self.assertEqual(self.sql_out.read_text(encoding="utf-8").count("RESET 'execution.savepoint.path';"), 2)

    def test_cancel_mode(self):
        srv, st = self.flink([{"jid": "j1", "name": "p/b", "state": "RUNNING"}])
        self.assertEqual(self.run_main(srv, MODE="cancel"), 0)
        self.assertEqual(st["stopped"], [("j1", "cancel")])
        self.assertNotIn("s3://", self.sql_out.read_text(encoding="utf-8"))

    def test_dry_run_stops_nothing(self):
        srv, st = self.flink([{"jid": "j1", "name": "p/a", "state": "RUNNING"}])
        self.assertEqual(self.run_main(srv, DRY_RUN="true"), 0)
        self.assertEqual(st["stopped"], [])

    def test_unnamed_job_in_sql_fails(self):
        self.sql_in.write_text("INSERT INTO t SELECT 1;\n", encoding="utf-8")
        srv, st = self.flink([])
        self.assertEqual(self.run_main(srv), 1)

    def test_same_rules_as_checker(self):
        """検査 L (check_dataproducts.job_units) と、実行時の job_names が、実際の SQL で、同じ名前を返す"""
        sys.path.insert(0, str(ROOT / "tests"))
        import check_dataproducts as c
        for f in sorted(ROOT.glob("dataproduct/dataproduct-*/flink/*.sql")):
            text = f.read_text(encoding="utf-8")
            self.assertEqual(self.fr.job_names(text), [n for _, n in c.job_units(text)], f.name)


class TestRegisterSchemas(unittest.TestCase):
    def setUp(self):
        self.rs = load("register_schemas")
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        d = Path(self.tmp.name)
        (d / "orders-event.avsc").write_text('{"type":"record","name":"A","fields":[]}', encoding="utf-8")
        (d / "sales-trend.avsc").write_text('{"type":"record","name":"B","fields":[]}', encoding="utf-8")
        self.dir = d

    def run_main(self, status_for):
        seen = {}

        def h(method, path, body, headers):
            if path == "/token":
                return 200, {"access_token": "tok"}
            m = re.match(r"/apis/ccompat/v7/subjects/([\w.-]+)/versions", path)
            if m:
                seen[m.group(1)] = headers.get("Authorization")
                s = status_for(m.group(1))
                return s, ({"id": 7} if s == 200 else {"message": "incompatible"})
            return 404, {}
        srv = Server(h)
        self.addCleanup(srv.close)
        env = {"KEYCLOAK_TOKEN_URL": srv.url + "/token", "REGISTRY_CLIENT_ID": "c", "REGISTRY_CLIENT_SECRET": "s", "APICURIO_REGISTRY_URL": srv.url}
        old = {k: os.environ.get(k) for k in env}
        os.environ.update(env)
        try:
            return self.rs.main(["x", str(self.dir)]), seen
        finally:
            for k, v in old.items():
                os.environ.pop(k, None) if v is None else os.environ.__setitem__(k, v)

    def test_subjects_and_bearer(self):
        rc, seen = self.run_main(lambda s: 200)
        self.assertEqual(rc, 0)
        self.assertEqual(sorted(seen), ["orders-event-value", "sales-trends-value"])
        self.assertTrue(all(v == "Bearer tok" for v in seen.values()))

    def test_incompatible_fails_the_sync(self):
        rc, _ = self.run_main(lambda s: 409 if s == "sales-trends-value" else 200)
        self.assertEqual(rc, 1, "互換性の違反は、失敗で終わる (Sync を止める)")

    def test_missing_env(self):
        for k in ("KEYCLOAK_TOKEN_URL", "REGISTRY_CLIENT_ID", "REGISTRY_CLIENT_SECRET", "APICURIO_REGISTRY_URL"):
            os.environ.pop(k, None)
        self.assertEqual(self.rs.main(["x", str(self.dir)]), 2)


class TestSubmitScript(unittest.TestCase):
    def test_shell_syntax(self):
        r = subprocess.run(["sh", "-n", str(SCRIPTS / "flink_submit.sh")], capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr)


if __name__ == "__main__":
    unittest.main()
