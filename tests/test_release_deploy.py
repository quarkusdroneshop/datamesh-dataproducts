"""ArgoCD 用に生成したファイル (release/gen_deploy.py) が、生成器の出力と一致し、kustomize で組み立てられること。"""
import importlib.util
import shutil
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def load_gen():
    spec = importlib.util.spec_from_file_location("gen_deploy", ROOT / "release" / "gen_deploy.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def products():
    return sorted(p.parent.parent.name for p in ROOT.glob("dataproduct/dataproduct-*/deploy/jobs.yaml"))


class TestGeneratedDeploy(unittest.TestCase):
    def test_up_to_date(self):
        gen = load_gen()
        for product in products():
            sites = sorted(p.parent.parent.name for p in (ROOT / "sites").glob(f"*/{gen.short(product)}/kustomization.yaml"))
            self.assertTrue(sites, f"{product}: sites/<site>/{gen.short(product)} が、ありません")
            for path, text in gen.generate(product, sites).items():
                self.assertEqual(path.read_text(encoding="utf-8"), text,
                                 f"{path.relative_to(ROOT)} が、生成器の出力と違います。手で直さず、python3 release/gen_deploy.py {product} --sites {','.join(sites)} を実行してください")

    @unittest.skipUnless(shutil.which("kustomize"), "kustomize が、ありません")
    def test_kustomize_builds(self):
        gen = load_gen()
        r = subprocess.run(["kustomize", "build", str(ROOT / "release" / "base")], capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        for product in products():
            for d in sorted((ROOT / "sites").glob(f"*/{gen.short(product)}")):
                r = subprocess.run(["kustomize", "build", str(d)], capture_output=True, text=True)
                self.assertEqual(r.returncode, 0, f"{d.relative_to(ROOT)}: {r.stderr[:300]}")
                kinds = ["kind: Job", "argocd.argoproj.io/sync-wave: \"1\""]          # スキーマ登録 (wave 1) は、全プロダクトにある
                if list((ROOT / "dataproduct" / product / "flink").glob("*.sql")):
                    kinds.append("argocd.argoproj.io/sync-wave: \"2\"")                  # ジョブの入れ替えは、SQL があるときだけ
                if (ROOT / "dataproduct" / product / "deploy" / "topics.yaml").exists():
                    kinds.append("kind: KafkaTopic")
                for kind in kinds:
                    self.assertIn(kind, r.stdout, f"{d.relative_to(ROOT)}: {kind}")

    def test_every_flink_job_is_named_in_submit_job(self):
        """各プロダクトの SQL ごとに、入れ替えの Job が 1 つある (SQL を足して、Job を忘れない)"""
        gen = load_gen()
        for product in products():
            jobs = (ROOT / "dataproduct" / product / "deploy" / "jobs.yaml").read_text(encoding="utf-8")
            for sql in (ROOT / "dataproduct" / product / "flink").glob("*.sql"):
                self.assertIn(f"/sql/{sql.name}", jobs, f"{product}: {sql.name} の入れ替え Job が、ありません")


if __name__ == "__main__":
    unittest.main()
