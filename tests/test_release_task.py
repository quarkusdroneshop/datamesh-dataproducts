"""Task dataproducts-release (pipeline/release-task.yaml) のスクリプトを、偽の oc で動かして確かめる。
Sync してよいもの (auto) だけを Sync し、manual / blocked は、Sync しないこと。"""
import os
import re
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TASK = ROOT / "pipeline" / "release-task.yaml"

FAKE_OC = r'''#!/bin/bash
# 偽の oc: 呼ばれた変更 (patch) を、記録する
echo "oc $*" >> "$FAKE_LOG"
case "$1 $2" in
  "get route") echo "argocd.example.com"; exit 0 ;;
  "get application")
    APP="$3"
    N=$(grep -c "^oc patch application $APP .*\"operation\":{" "$FAKE_LOG")
    case ",$FAKE_MISSING," in *",$APP,"*) exit 1 ;; esac
    case "$*" in
      *'{.operation}'*) ;;
      # Sync を始めるたびに、開始時刻が変わる。FAKE_STALE=1 なら、変わらない (前回の結果のまま)
      *operationState.startedAt*) echo -n "t${FAKE_STALE:+0}"; [ -n "$FAKE_STALE" ] || echo -n "$N" ;;
      *PruneSkipped*) [ "$N" -lt 2 ] && printf '%b' "$FAKE_LEFT" ;;
      *syncResult.revision*) echo -n "$FAKE_SYNCED_REV" ;;
      *targetRevision*) echo -n "pinned123" ;;
      *operationState.phase*) v="FAKE_PHASE_${APP//-/_}"; echo -n "${!v:-Succeeded}" ;;
      *operationState.message*) echo -n "sync failed (fake)" ;;
      *quality-gate*) echo -n "$FAKE_GATE" ;;
      *sync.status*)
        # 残りがあるときは、削除の Sync (2 回目) が終わるまで OutOfSync
        if [ -n "$FAKE_LEFT" ] && [ "$N" -lt 2 ]; then echo -n OutOfSync; else echo -n "${FAKE_SYNC:-Synced}"; fi ;;
      *health.status*) echo -n "Healthy" ;;
    esac
    exit 0 ;;
  "patch application") exit 0 ;;
esac
exit 0
'''


def script():
    text = TASK.read_text(encoding="utf-8")
    m = re.search(r"      script: \|\n((?:        .*\n|\n)+)", text)
    body = "\n".join(line[8:] if line.startswith("        ") else line for line in m.group(1).split("\n"))
    return body


class TestReleaseTask(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="dprel-"))
        self.addCleanup(lambda: __import__("shutil").rmtree(self.tmp, ignore_errors=True))
        (self.tmp / "bin").mkdir()
        oc = self.tmp / "bin" / "oc"
        oc.write_text(FAKE_OC, encoding="utf-8")
        oc.chmod(oc.stat().st_mode | stat.S_IEXEC)
        self.log = self.tmp / "oc.log"
        self.work = self.tmp / "work"
        (self.work / "target/test-report").mkdir(parents=True)
        self.result, self.url = self.tmp / "decision", self.tmp / "url"
        s = script().replace("$(results.decision.path)", str(self.result)).replace("$(results.argocd-url.path)", str(self.url))
        self.sh = self.tmp / "release.sh"
        self.sh.write_text(s, encoding="utf-8")

    def gate(self, auto=(), hold=(), with_json=True):
        d = self.work / "target/test-report"
        if with_json:
            (d / "release-gate.json").write_text("{}", encoding="utf-8")
        (d / "release-auto-sync").write_text("".join(f"{a}\n" for a in auto), encoding="utf-8")
        (d / "release-hold").write_text("".join(f"{a}\t{lv}\t{r}\n" for a, lv, r in hold), encoding="utf-8")

    def run_task(self, dry="false", missing="", **env):
        e = {"PATH": f"{self.tmp / 'bin'}:/usr/bin:/bin", "FAKE_LOG": str(self.log), "FAKE_MISSING": missing, "REVISION": "abc1234567890",
             "ARGOCD_NS": "openshift-gitops", "SYNC_TIMEOUT": "3", "DRY_RUN": dry}
        e.update(env)
        r = subprocess.run(["bash", str(self.sh)], cwd=self.work, env=e, capture_output=True, text=True, timeout=60)
        calls = self.log.read_text(encoding="utf-8").splitlines() if self.log.exists() else []
        return r, calls

    def patches(self, calls, app):
        return [c for c in calls if c.startswith("oc patch application " + app + " ")]

    def test_no_gate_file_syncs_nothing(self):
        r, calls = self.run_task()
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(self.result.read_text(), "none")
        self.assertEqual([c for c in calls if "patch" in c], [])

    def test_auto_is_synced_at_the_judged_revision(self):
        self.gate(auto=["dp-asite-a"])
        r, calls = self.run_task()
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        ps = self.patches(calls, "dp-asite-a")
        self.assertTrue(any('"targetRevision":"abc1234567890"' in p and 'quality-gate":"passed"' in p for p in ps), ps)
        self.assertTrue(any('"operation":{"initiatedBy"' in p and '"revision":"abc1234567890"' in p for p in ps), "検査した版で、Sync する")
        self.assertEqual(self.result.read_text(), "auto-synced=1 held=0 skipped=0")
        self.assertEqual(self.url.read_text(), "https://argocd.example.com/applications")

    def test_manual_is_pinned_but_never_synced(self):
        self.gate(hold=[("dp-asite-b", "manual", "型が変わった")])
        r, calls = self.run_task()
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        ps = self.patches(calls, "dp-asite-b")
        self.assertEqual(len(ps), 1, ps)
        self.assertIn('quality-gate":"manual"', ps[0])
        self.assertIn('"targetRevision":"abc1234567890"', ps[0], "人が Sync したとき、検査した版が反映される")
        self.assertNotIn("operation", ps[0], "Sync の操作を、書かない")
        self.assertIn("型が変わった", r.stdout)
        self.assertEqual(self.result.read_text(), "auto-synced=0 held=1 skipped=0")

    def test_blocked_does_not_change_the_revision(self):
        self.gate(hold=[("dp-asite-c", "blocked", "検査のエラー")])
        r, calls = self.run_task()
        ps = self.patches(calls, "dp-asite-c")
        self.assertEqual(len(ps), 1)
        self.assertIn('quality-gate":"blocked"', ps[0])
        self.assertNotIn("targetRevision", ps[0], "壊れた版を、Sync の候補に、しない")
        self.assertNotIn("operation", ps[0])

    def test_mixed_only_auto_is_synced(self):
        self.gate(auto=["dp-asite-a"], hold=[("dp-asite-b", "manual", "x"), ("dp-asite-c", "blocked", "y")])
        r, calls = self.run_task()
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        synced = [a for a in ("dp-asite-a", "dp-asite-b", "dp-asite-c") if any('"operation":{"initiatedBy"' in p for p in self.patches(calls, a))]
        self.assertEqual(synced, ["dp-asite-a"])
        self.assertEqual(self.result.read_text(), "auto-synced=1 held=2 skipped=0")

    def test_auto_does_not_jump_over_a_pending_manual(self):
        self.gate(auto=["dp-asite-a"])
        r, calls = self.run_task(FAKE_GATE="manual", FAKE_SYNC="OutOfSync")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        ps = self.patches(calls, "dp-asite-a")
        self.assertEqual(len(ps), 1, ps)
        self.assertNotIn("operation", ps[0])
        self.assertNotIn("quality-gate", ps[0], "保留の印を、残す")
        self.assertEqual(self.result.read_text(), "auto-synced=0 held=1 skipped=0")

    def operations(self, calls, app):
        return [c for c in self.patches(calls, app) if '"operation":{' in c]

    def test_leftover_configmaps_are_pruned_by_a_selective_sync(self):
        self.gate(auto=["dp-asite-a"])
        r, calls = self.run_task(SYNC_TIMEOUT="30", FAKE_LEFT="ConfigMap demo a-sql-old\\nConfigMap demo a-schemas-old\\n")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        ops = self.operations(calls, "dp-asite-a")
        self.assertEqual(len(ops), 2, ops)
        self.assertNotIn('"prune"', ops[0])
        self.assertIn('"prune":true', ops[1])
        for name in ("a-sql-old", "a-schemas-old"):
            self.assertIn('{"group":"","kind":"ConfigMap","namespace":"demo","name":"%s"}' % name, ops[1])
        self.assertEqual(self.result.read_text(), "auto-synced=1 held=0 skipped=0")

    def test_other_leftovers_are_not_pruned(self):
        self.gate(auto=["dp-asite-a"])
        r, calls = self.run_task(FAKE_LEFT="ConfigMap demo a-sql-old\\nKafkaTopic demo old-topic\\n")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(len(self.operations(calls, "dp-asite-a")), 1, "トピックがあるときは、何も削除しない")
        self.assertIn("old-topic", r.stdout)
        self.assertEqual(self.result.read_text(), "auto-synced=1 held=0 skipped=0")

    def test_previous_result_is_not_taken_as_this_sync(self):
        self.gate(auto=["dp-asite-a"])
        r, calls = self.run_task(FAKE_STALE="1")
        self.assertEqual(r.returncode, 1, r.stdout)
        self.assertTrue(self.result.read_text().startswith("timeout"))

    def test_manual_synced_by_a_person_is_released_even_if_out_of_sync(self):
        self.gate(auto=["dp-asite-a"])
        r, calls = self.run_task(SYNC_TIMEOUT="30", FAKE_GATE="manual", FAKE_SYNCED_REV="pinned123", FAKE_LEFT="ConfigMap demo a-sql-old\\n")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(self.result.read_text(), "auto-synced=1 held=0 skipped=0")

    def test_failed_sync_stops_and_fails(self):
        self.gate(auto=["dp-asite-a", "dp-asite-z"])
        r, calls = self.run_task(FAKE_PHASE_dp_asite_a="Failed")
        self.assertEqual(r.returncode, 1, r.stdout)
        self.assertEqual(self.patches(calls, "dp-asite-z"), [], "失敗したら、次の Application を、Sync しない")
        self.assertTrue(self.result.read_text().startswith("failed"))

    def test_missing_application_is_skipped(self):
        self.gate(auto=["dp-asite-a"])
        r, calls = self.run_task(missing="dp-asite-a")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(self.patches(calls, "dp-asite-a"), [])
        self.assertEqual(self.result.read_text(), "auto-synced=0 held=0 skipped=1")

    def test_dry_run_changes_nothing(self):
        self.gate(auto=["dp-asite-a"], hold=[("dp-asite-b", "manual", "x")])
        r, calls = self.run_task(dry="true")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual([c for c in calls if c.startswith("oc patch")], [])
        self.assertIn("[DRY_RUN]", r.stdout)

    def test_task_yaml_is_wired_like_the_pipeline(self):
        text = TASK.read_text(encoding="utf-8")
        for needle in ("name: dataproducts-release", "name: REVISION", "name: DRY_RUN", "results.decision.path"):
            self.assertIn(needle, text)
        p = (ROOT / "pipeline" / "release-pipeline.yaml").read_text(encoding="utf-8")
        self.assertIn("name: release-datamesh-dataproducts", p)
        self.assertIn("taskRef: {kind: Task, name: dataproducts-release}", p)
        self.assertIn("$(tasks.fetch-repository.results.commit)", p)
        self.assertIn("release-pipeline.yaml", (ROOT / "pipeline" / "kustomization.yaml").read_text(encoding="utf-8"))
        # ArgoCD の URL は、いつも (finally で) 返す。AUTO_RELEASE が false でも、BASE が空でも
        self.assertIn("$(finally.show-argocd-url.results.argocd-url)", p)
        self.assertIn("name: show-argocd-url", p.split("finally:", 1)[1])
        self.assertIn("release-task.yaml", (ROOT / "pipeline" / "kustomization.yaml").read_text(encoding="utf-8"))


class TestTextOutputs(unittest.TestCase):
    def test_reason_is_safe_to_embed_in_json(self):
        import sys
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        import dp_gate
        with tempfile.TemporaryDirectory() as d:
            res = {"auto_sync": ["dp-a-x"], "products": {
                "p": {"level": "manual", "applications": ["dp-a-p"], "reasons": ['引用符 " と \\ と\n改行\tタブ を含む理由']}}}
            dp_gate.write_text_outputs(d, res)
            line = (Path(d) / "release-hold").read_text(encoding="utf-8")
            self.assertEqual(line.count("\n"), 1)
            self.assertEqual(line.count("\t"), 2)
            for bad in ('"', "\\"):
                self.assertNotIn(bad, line)
            self.assertEqual((Path(d) / "release-auto-sync").read_text(encoding="utf-8"), "dp-a-x\n")


if __name__ == "__main__":
    unittest.main()
