#!/usr/bin/env python3
"""サイト側の、承認済みオンボーディングのリリース (標準ライブラリだけ。CronJob が、main のこのファイルを動かす)。

動き (承認 1 件ごと・順に。失敗したら、そこで止める。自動のやり直しはしない):
  1. Console から、このサイトの承認済み一覧を取る (GET /api/onboarding/approved?site=…・トークン)
  2. 承認のコミットを取得し、もう一度検査する (check_onboarding.py: 範囲・生成器との一致・既存の検査 A〜L。検査のコードは、main のもの)
  3. PII が「含まない」で、ブランチの先頭が、承認したコミットと同じことを確かめる
  4. Application を、そのコミットに固定して作る (AppProject dataproducts。既存の別の Application は、上書きしない)
  5. Sync して、Synced と Healthy を待つ
  6. 結果を Console に報告する (POST /api/onboarding/<id>/released)。報告のあったものは、次から出ない
RELEASE_DRY_RUN=true (初期値) では、1〜4 の「やること」を表示するだけ。クラスタにも Console にも、書かない。
"""
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,62}$")
SHA_RE = re.compile(r"^[0-9a-f]{40}$")
SITE_DIR = {"A": "asite", "B": "bsite", "C": "csite"}
LABEL = "quarkusdroneshop.io/onboarding-id"
PROJECT = "dataproducts"


class Stop(Exception):
    """この承認を、Sync せずに止める (報告する status と理由)"""
    def __init__(self, status, message):
        super().__init__(message); self.status = status; self.message = message


class Console:
    def __init__(self, url, token, timeout=20):
        self.url, self.token, self.timeout = url.rstrip("/"), token, timeout

    def _req(self, method, path, body=None):
        req = urllib.request.Request(self.url + path, method=method, data=None if body is None else json.dumps(body).encode(),
                                     headers={"X-Console-Token": self.token, "Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=self.timeout) as r:
            return json.loads(r.read().decode())

    def approved(self, site): return self._req("GET", "/api/onboarding/approved?site=%s" % site)["approved"]
    def report(self, pid, status, message): return self._req("POST", "/api/onboarding/%s/released" % pid, dict(status=status, message=message))


class Kube:
    """ArgoCD の Application だけを扱う (クラスタ内の ServiceAccount の権限で)"""
    def __init__(self, ns, host=None, token=None, ca=None):
        d = "/var/run/secrets/kubernetes.io/serviceaccount/"
        self.ns = ns
        self.base = "https://%s:%s" % (os.environ.get("KUBERNETES_SERVICE_HOST", "kubernetes.default.svc"), os.environ.get("KUBERNETES_SERVICE_PORT", "443")) if host is None else host
        self.token = token or open(d + "token").read().strip()
        import ssl
        self.ctx = ssl.create_default_context(cafile=ca or d + "ca.crt")

    def _req(self, method, name, body=None, ctype="application/json"):
        path = "/apis/argoproj.io/v1alpha1/namespaces/%s/applications%s" % (self.ns, "/" + name if name else "")
        req = urllib.request.Request(self.base + path, method=method, data=None if body is None else json.dumps(body).encode(),
                                     headers={"Authorization": "Bearer " + self.token, "Content-Type": ctype})
        try:
            with urllib.request.urlopen(req, timeout=20, context=self.ctx) as r:
                return json.loads(r.read().decode())
        except urllib.error.HTTPError as e:
            if e.code == 404 and method == "GET": return None
            raise RuntimeError("Application の %s が失敗しました (HTTP %d)" % (method, e.code))

    def list(self, selector):
        path = "/apis/argoproj.io/v1alpha1/namespaces/%s/applications?labelSelector=%s" % (self.ns, urllib.request.quote(selector))
        req = urllib.request.Request(self.base + path, headers={"Authorization": "Bearer " + self.token})
        with urllib.request.urlopen(req, timeout=20, context=self.ctx) as r:
            return json.loads(r.read().decode()).get("items", [])

    def get(self, name): return self._req("GET", name)
    def create(self, obj): return self._req("POST", "", obj)
    def patch(self, name, body): return self._req("PATCH", name, body, "application/merge-patch+json")


def sh(args, cwd=None, timeout=240):
    r = subprocess.run(args, cwd=cwd, capture_output=True, text=True, timeout=timeout)
    return r.returncode, (r.stdout or "") + (r.stderr or "")


def validate(a, site):
    """Console が返した承認の内容を、疑って確かめる (Console が壊れても、他のものを配備しない)"""
    name = a.get("name", "")
    if not re.match(r"^[0-9a-f]{6,16}$", a.get("id", "") or ""): raise Stop("blocked", "id が不正です")
    if not NAME_RE.match(name or ""): raise Stop("blocked", "名前が不正です")
    if a.get("site") != site: raise Stop("blocked", "サイトが違います")
    if a.get("branch") != "dataproduct/%s" % name: raise Stop("blocked", "ブランチ名が、名前と合いません")
    if not SHA_RE.match(a.get("commit", "") or ""): raise Stop("blocked", "コミットが 40 桁の 16 進ではありません")
    if a.get("pii") != "no": raise Stop("blocked", "PII が「含まない」ではありません")
    for k in ("source_topic", "compat"):
        if not re.match(r"^[A-Za-z0-9._-]{1,200}$", a.get(k, "") or ""): raise Stop("blocked", "%s が不正です" % k)


def app_name(site, name): return "datamesh-%s" % name      # サイトは、クラスタが決める (名前に入れない)


def desired_application(a, repo_url, argocd_ns, dest_ns):
    """Application の中身。コミットに固定し、AppProject dataproducts に属させる。自動 Sync は付けない (Sync は、この処理が明示的に指示する)"""
    name, sd = a["name"], SITE_DIR[a["site"]]
    return {"apiVersion": "argoproj.io/v1alpha1", "kind": "Application",
            "metadata": {"name": app_name(a["site"], name), "namespace": argocd_ns,
                         "labels": {"quarkusdroneshop.io/dataproduct": "dataproduct-" + name, LABEL: a["id"]},
                         "annotations": {"quarkusdroneshop.io/quality-gate": "onboarding-approved", "quarkusdroneshop.io/approved-commit": a["commit"]}},
            "spec": {"project": PROJECT,
                     "source": {"repoURL": repo_url, "targetRevision": a["commit"], "path": "sites/%s/%s" % (sd, name)},
                     "destination": {"server": "https://kubernetes.default.svc", "namespace": dest_ns},
                     "syncPolicy": {"syncOptions": ["PruneLast=true"]}}}


def recheck(a, work, repo_url, registry, log):
    """main と、承認のブランチを取得し、検査を、もう一度する。検査のコードは、main のもの"""
    main, br = os.path.join(work, "main"), os.path.join(work, "branch")
    for args in (["git", "clone", "-q", "--depth=1", repo_url, main],
                 ["git", "clone", "-q", "--depth=50", "--branch", a["branch"], repo_url, br]):
        rc, out = sh(args)
        if rc: raise Stop("failed", "取得に失敗しました: %s" % out.strip()[-160:])
    rc, head = sh(["git", "rev-parse", "HEAD"], cwd=br)
    if head.strip() != a["commit"]:
        raise Stop("blocked", "ブランチの先頭 (%s) が、承認したコミット (%s) と違います。承認し直してください" % (head.strip()[:7], a["commit"][:7]))
    cmd = [sys.executable, "-I", os.path.join(main, "tests", "check_onboarding.py"), "--branch", br, "--main", main, "--name", a["name"], "--site", a["site"],
           "--source-topic", a["source_topic"], "--compat", a["compat"]] + (["--registry", registry] if registry else [])
    rc, out = sh(cmd, timeout=600)
    try: rep = json.loads(out.strip().splitlines()[-1])
    except Exception: raise Stop("failed", "検査の結果を読めません")
    for c in rep.get("checks", []): log("    [%s] %s %s" % (c["level"], c["label"], c.get("detail", "")[:90]))
    if not rep.get("ok"): raise Stop("blocked", "もう一度の検査で、止める項目があります: %s" % rep.get("summary", ""))
    gen = a["name"]
    if not os.path.isfile(os.path.join(br, "dataproduct", "dataproduct-%s" % gen, "flink", "%s-copy.sql" % gen)): raise Stop("blocked", "配備物 (全項目コピー) が、ブランチにありません")
    return main, br


def wait_synced(kube, name, commit, timeout, sleep=time.sleep, now=time.time):
    end = now() + timeout
    while now() < end:
        app = kube.get(name) or {}
        st = app.get("status") or {}
        op = st.get("operationState") or {}
        if op.get("phase") in ("Failed", "Error"): return False, "Sync が失敗しました: %s" % (op.get("message") or "")[:160]
        if op.get("phase") == "Succeeded" and (st.get("sync") or {}).get("status") == "Synced" and (st.get("health") or {}).get("status") == "Healthy" \
                and (st.get("sync") or {}).get("revision") == commit:
            return True, "Synced / Healthy (%s)" % commit[:7]
        sleep(5)
    return False, "%d 秒以内に、Synced / Healthy になりませんでした" % timeout


def release_one(a, o, kube, console, log, work):
    validate(a, o["site"])
    log("== %s (%s サイト) コミット %s" % (a["name"], a["site"], a["commit"][:7]))
    recheck(a, work, o["repo_url"], o["registry"], log)
    want = desired_application(a, o["repo_url"], o["argocd_ns"], o["dest_ns"])
    cur = kube.get(want["metadata"]["name"])
    if cur and (cur["metadata"].get("labels") or {}).get(LABEL) != a["id"]:
        raise Stop("blocked", "同じ名前の Application %s が、すでにあります (この依頼のものではないため、上書きしません)" % want["metadata"]["name"])
    log("  Application %s を、コミット %s に固定して %s" % (want["metadata"]["name"], a["commit"][:7], "更新" if cur else "作成"))
    if o["dry_run"]:
        log("  [DRY_RUN] 作成・Sync・Console への報告は、しません"); return "dry-run"
    if cur: kube.patch(want["metadata"]["name"], {"metadata": {"labels": want["metadata"]["labels"], "annotations": want["metadata"]["annotations"]}, "spec": want["spec"]})
    else: kube.create(want)
    kube.patch(want["metadata"]["name"], {"operation": {"initiatedBy": {"username": "onboarding-release"}, "sync": {"revision": a["commit"], "syncOptions": ["PruneLast=true"]}}})
    ok, msg = wait_synced(kube, want["metadata"]["name"], a["commit"], o["sync_timeout"])
    log("  " + msg)
    if not ok: raise Stop("failed", msg)
    return "synced"


def adopt_main(o, console, kube, log, work):
    """Sync 済みで、承認のコミットに固定したままの Application が、main に取り込まれたら、targetRevision を main に付け替える。
    取り込みは、人が、マージコミットで行う (squash は、固定したコミットが main から辿れなくなるので、付け替えない)。
    付け替えるのは、そのコミットが main の祖先で、かつ、配備物 (sites/<site>/<名前>/ と dataproduct/dataproduct-<名前>/) の内容が main でも同じときだけ。"""
    apps = [x for x in kube.list(LABEL) if SHA_RE.match(((x.get("spec") or {}).get("source") or {}).get("targetRevision", "") or "")]
    if not apps: return
    bare = os.path.join(work, "main.git")
    rc, out = sh(["git", "clone", "-q", "--bare", "--filter=blob:none", o["repo_url"], bare], timeout=300)
    if rc: log("main の取得に失敗しました (付け替えを、次の回に回します): %s" % out.strip()[-120:]); return
    for x in apps:
        meta, src = x["metadata"], x["spec"]["source"]
        commit, path = src["targetRevision"], src.get("path", "")
        m = re.match(r"^sites/(asite|bsite|csite)/([a-z0-9][a-z0-9-]{0,62})$", path)
        pid = (meta.get("labels") or {}).get(LABEL, "")
        if not m or not re.match(r"^[0-9a-f]{6,16}$", pid): continue
        rc, _ = sh(["git", "merge-base", "--is-ancestor", commit, "refs/heads/main"], cwd=bare)
        if rc:
            log("  %s: コミット %s は、まだ main に取り込まれていません (人が、マージコミットで、取り込みます)" % (meta["name"], commit[:7])); continue
        same = all(sh(["git", "rev-parse", "%s:%s" % (r, d)], cwd=bare)[1].strip() == sh(["git", "rev-parse", "%s:%s" % ("refs/heads/main", d)], cwd=bare)[1].strip()
                   and sh(["git", "rev-parse", "%s:%s" % (r, d)], cwd=bare)[0] == 0 for r in (commit,) for d in (path, "dataproduct/dataproduct-" + m.group(2)))
        if not same:
            log("  %s: main に取り込まれていますが、配備物の内容が、承認したものと違います。固定したままにします (人が確認してください)" % meta["name"]); continue
        log("  %s: コミット %s が main に取り込まれ、内容も同じです → targetRevision を main に付け替えます" % (meta["name"], commit[:7]))
        if o["dry_run"]:
            log("  [DRY_RUN] 付け替えは、しません"); continue
        kube.patch(meta["name"], {"metadata": {"annotations": {"quarkusdroneshop.io/merged-to-main": commit}}, "spec": {"source": {"targetRevision": "main"}}})
        try: console.report(pid, "merged", "main に取り込まれました (%s)" % commit[:7])
        except Exception as e: log("  Console への報告に失敗: %s" % e)


def run(o, console, kube, log=print):
    """承認を順に処理する。→ 終了コード (0 = 全部、順調。1 = 止めたものがある)"""
    items = console.approved(o["site"])
    log("承認済み (%s サイト): %d 件%s" % (o["site"], len(items), "  [DRY_RUN]" if o["dry_run"] else ""))
    code = _release_all(items, o, console, kube, log)
    work = tempfile.mkdtemp(prefix="onb-main-")
    try: adopt_main(o, console, kube, log, work)
    except Exception as e: log("main への付け替えの確認に失敗: %s" % str(e)[:160])
    finally: shutil.rmtree(work, ignore_errors=True)
    return code


def _release_all(items, o, console, kube, log):
    for a in items:
        work = tempfile.mkdtemp(prefix="onb-")
        try:
            status = release_one(a, o, kube, console, log, work)
            if status == "synced": console.report(a["id"], "synced", "Synced / Healthy (%s)" % a["commit"][:7])
        except Stop as e:
            log("  止めました (%s): %s" % (e.status, e.message))
            if not o["dry_run"]:
                try: console.report(a["id"], e.status, e.message)
                except Exception as x: log("  Console への報告に失敗: %s" % x)
            return 1                                      # そこで止める。自動のやり直しはしない
        except Exception as e:
            log("  失敗 (%s)" % str(e)[:160])
            if not o["dry_run"]:
                try: console.report(a["id"], "failed", str(e)[:200])
                except Exception: pass
            return 1
        finally:
            shutil.rmtree(work, ignore_errors=True)
    return 0


def options(env=os.environ):
    site = env.get("SITE", "").upper()
    if site not in SITE_DIR: raise SystemExit("SITE は A / B / C です")
    return dict(site=site, dry_run=env.get("RELEASE_DRY_RUN", "true").lower() != "false",
                repo_url=env.get("REPO_URL", "https://github.com/quarkusdroneshop/datamesh-dataproducts.git"), registry=env.get("REGISTRY_URL", ""),
                argocd_ns=env.get("ARGOCD_NAMESPACE", "openshift-gitops"), dest_ns=env.get("DEST_NAMESPACE", "quarkusdroneshop-demo"),
                sync_timeout=int(env.get("SYNC_TIMEOUT", "900")))


if __name__ == "__main__":
    o = options()
    c = Console(os.environ["CONSOLE_URL"], os.environ["CONSOLE_TOKEN"])
    sys.exit(run(o, c, Kube(o["argocd_ns"])))
