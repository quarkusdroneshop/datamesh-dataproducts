import os, subprocess, sys, tempfile, unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "release"))
import onboarding_release as R

SHA = "a" * 40
A = dict(id="0123456789ab", name="demo-x", site="B", branch="dataproduct/demo-x", commit=SHA, source_topic="t_x", compat="BACKWARD", pii="no")
O = dict(site="B", dry_run=False, repo_url="https://example/r.git", registry="", argocd_ns="openshift-gitops", dest_ns="quarkusdroneshop-demo", sync_timeout=1)


class FakeKube:
    def __init__(self, existing=None, final=None):
        self.apps = dict(existing or {}); self.calls = []; self.final = final
    def get(self, n): return self.apps.get(n)
    def list(self, selector): return [a for a in self.apps.values() if R.LABEL in (a.get("metadata", {}).get("labels") or {})]
    def create(self, o): self.calls.append(("create", o["metadata"]["name"])); self.apps[o["metadata"]["name"]] = o
    def patch(self, n, b):
        self.calls.append(("patch", n, sorted(b)))
        if "operation" in b and self.final: self.apps[n].setdefault("status", {}).update(self.final)


class FakeConsole:
    def __init__(self, items): self.items = items; self.reports = []
    def approved(self, site): return self.items
    def report(self, pid, status, msg): self.reports.append((pid, status, msg))


OK = dict(operationState=dict(phase="Succeeded"), sync=dict(status="Synced", revision=SHA), health=dict(status="Healthy"))


class T(unittest.TestCase):
    def setUp(self):
        self._rc = R.recheck; R.recheck = lambda a, w, u, r, log: None
    def tearDown(self): R.recheck = self._rc

    def test_validate_rejects_bad_values(self):
        for k, v in (("id", "zz"), ("name", "Bad_Name"), ("site", "A"), ("branch", "main"), ("commit", "abc"), ("commit", "g" * 40), ("pii", "yes"), ("pii", ""), ("source_topic", "a b"), ("compat", "")):
            with self.assertRaises(R.Stop, msg=k): R.validate(dict(A, **{k: v}), "B")
        R.validate(A, "B")

    def test_application_is_pinned_and_in_restricted_project(self):
        d = R.desired_application(A, O["repo_url"], "openshift-gitops", "quarkusdroneshop-demo")
        self.assertEqual(d["metadata"]["name"], "datamesh-demo-x"); self.assertEqual(d["spec"]["project"], "dataproducts")
        self.assertEqual(d["spec"]["source"]["targetRevision"], SHA); self.assertEqual(d["spec"]["source"]["path"], "sites/bsite/demo-x")
        self.assertNotIn("automated", d["spec"]["syncPolicy"])
        self.assertEqual(d["spec"]["destination"]["namespace"], "quarkusdroneshop-demo")

    def test_dry_run_changes_nothing_and_reports_nothing(self):
        k, c = FakeKube(), FakeConsole([A]); logs = []
        self.assertEqual(R.run(dict(O, dry_run=True), c, k, logs.append), 0)
        self.assertEqual(k.calls, []); self.assertEqual(c.reports, []); self.assertTrue(any("DRY_RUN" in l for l in logs))

    def test_release_creates_syncs_and_reports(self):
        k, c = FakeKube(final=OK), FakeConsole([A])
        self.assertEqual(R.run(O, c, k, lambda *a: None), 0)
        self.assertEqual([x[0] for x in k.calls], ["create", "patch"]); self.assertEqual(c.reports[0][:2], (A["id"], "synced"))

    def test_existing_foreign_application_is_not_overwritten(self):
        k = FakeKube(existing={"datamesh-demo-x": {"metadata": {"labels": {}}}}); c = FakeConsole([A])
        self.assertEqual(R.run(O, c, k, lambda *a: None), 1)
        self.assertEqual(k.calls, []); self.assertEqual(c.reports[0][1], "blocked")

    def test_same_request_updates_its_own_application(self):
        k = FakeKube(existing={"datamesh-demo-x": {"metadata": {"labels": {R.LABEL: A["id"]}}}}, final=OK); c = FakeConsole([A])
        self.assertEqual(R.run(O, c, k, lambda *a: None), 0)
        self.assertEqual([x[0] for x in k.calls], ["patch", "patch"])

    def test_failed_sync_stops_and_reports_failed(self):
        k = FakeKube(final=dict(operationState=dict(phase="Failed", message="boom"))); c = FakeConsole([A, dict(A, id="ba9876543210", name="demo-y")])
        self.assertEqual(R.run(O, c, k, lambda *a: None), 1)
        self.assertEqual(c.reports[0][1], "failed"); self.assertEqual(len(c.reports), 1)        # 次の依頼には、進まない

    def test_timeout_is_failure(self):
        ok, msg = R.wait_synced(FakeKube(existing={"x": {}}), "x", SHA, 0)
        self.assertFalse(ok)

    def test_recheck_blocks_when_branch_head_moved(self):
        R.recheck = self._rc
        with tempfile.TemporaryDirectory() as d:
            repo = Path(d) / "r"; repo.mkdir()
            g = lambda *a: subprocess.run(["git", "-c", "user.email=a@b", "-c", "user.name=t", *a], cwd=repo, check=True, capture_output=True)
            g("init", "-q", "-b", "main"); (repo / "f").write_text("1"); g("add", "-A"); g("commit", "-qm", "c"); g("checkout", "-qb", "dataproduct/demo-x")
            with self.assertRaises(R.Stop) as cm: R.recheck(A, str(Path(d) / "w"), str(repo), "", lambda *a: None)
            self.assertEqual(cm.exception.status, "blocked"); self.assertIn("承認し直して", cm.exception.message)

    def test_options_default_is_dry_run(self):
        self.assertTrue(R.options({"SITE": "c"})["dry_run"]); self.assertFalse(R.options({"SITE": "C", "RELEASE_DRY_RUN": "false"})["dry_run"])
        with self.assertRaises(SystemExit): R.options({"SITE": "X"})


class TestAdoptMain(unittest.TestCase):
    """承認のコミットが main に取り込まれたら、Application を main に付け替える"""
    def git(self, *a, cwd=None):
        return subprocess.run(["git", "-c", "user.email=a@b", "-c", "user.name=t", "-c", "commit.gpgsign=false", *a], cwd=cwd or self.repo, check=True, capture_output=True, text=True).stdout.strip()

    def setUp(self):
        self.d = tempfile.TemporaryDirectory(); self.repo = Path(self.d.name) / "r"; self.repo.mkdir()
        self.git("init", "-q", "-b", "main"); (self.repo / "README").write_text("x"); self.git("add", "-A"); self.git("commit", "-qm", "base")
        self.git("checkout", "-qb", "dataproduct/demo-x")
        for rel in ("sites/bsite/demo-x/kustomization.yaml", "dataproduct/dataproduct-demo-x/deploy/jobs.yaml"):
            (self.repo / rel).parent.mkdir(parents=True, exist_ok=True); (self.repo / rel).write_text("v1")
        self.git("add", "-A"); self.git("commit", "-qm", "product"); self.commit = self.git("rev-parse", "HEAD"); self.git("checkout", "-q", "main")
        self.o = dict(O, repo_url=str(self.repo))
        app = R.desired_application(dict(A, commit=self.commit), self.o["repo_url"], "openshift-gitops", "quarkusdroneshop-demo")
        self.kube = FakeKube(existing={"datamesh-demo-x": app}); self.console = FakeConsole([])
    def tearDown(self): self.d.cleanup()

    def adopt(self, dry=False):
        w = tempfile.mkdtemp(); logs = []
        R.adopt_main(dict(self.o, dry_run=dry), self.console, self.kube, logs.append, w); return "\n".join(logs)

    def rev(self): return self.kube.apps["datamesh-demo-x"]["spec"]["source"]["targetRevision"]

    def test_not_merged_stays_pinned(self):
        self.assertIn("まだ main に取り込まれていません", self.adopt()); self.assertEqual(self.rev(), self.commit); self.assertEqual(self.kube.calls, [])

    def test_merge_commit_switches_to_main_and_reports(self):
        self.git("merge", "--no-ff", "-qm", "merge", "dataproduct/demo-x")
        self.adopt()
        self.assertEqual([c[0] for c in self.kube.calls], ["patch"]); self.assertEqual(self.console.reports[0][:2], (A["id"], "merged"))

    def test_dry_run_does_not_switch(self):
        self.git("merge", "--no-ff", "-qm", "merge", "dataproduct/demo-x")
        self.assertIn("DRY_RUN", self.adopt(dry=True)); self.assertEqual(self.kube.calls, []); self.assertEqual(self.console.reports, [])

    def test_squash_is_not_adopted(self):
        self.git("merge", "--squash", "dataproduct/demo-x"); self.git("commit", "-qm", "squash")           # 同じ内容でも、承認のコミットは、main から辿れない
        self.assertIn("まだ main に取り込まれていません", self.adopt()); self.assertEqual(self.kube.calls, [])

    def test_merged_but_content_differs_stays_pinned(self):
        self.git("merge", "--no-ff", "-qm", "merge", "dataproduct/demo-x")
        (self.repo / "sites/bsite/demo-x/kustomization.yaml").write_text("v2-edited-on-main"); self.git("commit", "-qam", "edit")
        self.assertIn("内容が、承認したものと違います", self.adopt()); self.assertEqual(self.kube.calls, []); self.assertEqual(self.rev(), self.commit)

    def test_application_already_on_main_is_ignored(self):
        self.kube.apps["datamesh-demo-x"]["spec"]["source"]["targetRevision"] = "main"
        self.assertEqual(self.adopt(), ""); self.assertEqual(self.kube.calls, [])


if __name__ == "__main__":
    unittest.main()
