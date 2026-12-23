#!/usr/bin/env python3
"""Topic オンボーディングの依頼 (ブランチ dataproduct/<名前>) の検査。標準ライブラリだけで動く。

Developer Hub のテンプレートが、onboarding/<名前>/ に書いた内容を、承認の前に機械で確かめる。
このスクリプトは、検査される側 (ブランチ) ではなく、main から取って実行すること (ブランチの書き換えで、検査を弱められないように)。

使い方:
  python3 tests/check_onboarding.py --branch <ブランチの作業ディレクトリ> --name <名前> --site A --source-topic <topic> \\
      --compat BACKWARD [--registry <Apicurio の URL>] [--main <main の作業ディレクトリ>] [--base-ref origin/main]
出力: 標準出力の最後の 1 行が、JSON (ok / summary / checks)。終了コード: 0 = エラーなし、1 = エラーあり。
  checks[].level: ok | warn (人が決める点など。止めない) | ng (止める)
"""
import argparse
import importlib.util
import json
import re
import subprocess
import sys
import urllib.request
from pathlib import Path

NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,62}$")
OWNER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,79}$")
OUT_RE = re.compile(r"^dataproduct-[a-z0-9-]{1,80}$")
VISIBILITY = ("internal", "internal-restricted", "confidential")
MODES = ("BACKWARD", "FORWARD", "FULL")
# 秘密情報・個人情報らしい文字列 (実データ・認証情報は、置かない)
SENSITIVE = [
    (re.compile(r"(?i)\b(password|passwd|secret|api[_-]?key|access[_-]?token|bearer)\b\s*[:=]\s*\S+"), "認証情報らしい記述"),
    (re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"), "秘密鍵"),
    (re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b"), "メールアドレス"),
    (re.compile(r"\b\d{12,}\b"), "長い数字の並び (カード番号・口座番号など)"),
    (re.compile(r"\bgh[pousr]_[A-Za-z0-9]{20,}\b"), "GitHub のトークン"),
]


# ---- 単純な YAML の読み取り (テンプレートが書く範囲だけ。PyYAML は使わない) ----
def _strip_comment(s):
    q = False
    for i, ch in enumerate(s):
        if ch == '"' and (i == 0 or s[i - 1] != "\\"):
            q = not q
        elif ch == "#" and not q and (i == 0 or s[i - 1] in " \t"):
            return s[:i]
    return s


def _split_top(s, sep=","):
    out, depth, q, cur = [], 0, False, ""
    for i, ch in enumerate(s):
        if ch == '"' and (i == 0 or s[i - 1] != "\\"):
            q = not q
        if not q:
            if ch in "[{": depth += 1
            elif ch in "]}": depth -= 1
            elif ch == sep and depth == 0:
                out.append(cur); cur = ""; continue
        cur += ch
    if cur.strip(): out.append(cur)
    return out


def _scalar(v):
    v = v.strip()
    if v == "": return None
    if v.startswith('"'):
        return json.loads(v)
    if v.startswith("["):
        return [_scalar(x) for x in _split_top(v[1:-1])]
    if v.startswith("{"):
        d = {}
        for part in _split_top(v[1:-1]):
            k, _, val = part.partition(":")
            d[k.strip()] = _scalar(val)
        return d
    if v in ("null", "~"): return None
    if v in ("true", "false"): return v == "true"
    if re.fullmatch(r"-?\d+", v): return int(v)
    if re.fullmatch(r"-?\d+\.\d+", v): return float(v)
    return v


def parse_yaml(text):
    rows = []
    for raw in text.splitlines():
        s = _strip_comment(raw).rstrip()
        if s.strip():
            rows.append((len(s) - len(s.lstrip(" ")), s.strip()))

    def block(i, indent):
        if i < len(rows) and rows[i][1].startswith("- ") and rows[i][0] == indent:
            out = []
            while i < len(rows) and rows[i][0] == indent and rows[i][1].startswith("- "):
                item = rows[i][1][2:].strip()
                if re.match(r'^[A-Za-z_][\w-]*:(\s|$)', item) and not item.startswith("{"):
                    k, _, v = item.partition(":")
                    d = {k.strip(): _scalar(v)}
                    i += 1
                    while i < len(rows) and rows[i][0] > indent:
                        sub, i = block(i, rows[i][0])
                        d.update(sub)
                    out.append(d)
                else:
                    out.append(_scalar(item)); i += 1
            return out, i
        d = {}
        while i < len(rows) and rows[i][0] == indent and not rows[i][1].startswith("- "):
            k, sep, v = rows[i][1].partition(":")
            if not sep: raise ValueError("読み取れない行: " + rows[i][1][:60])
            k = k.strip(); i += 1
            if v.strip() == "" and i < len(rows) and rows[i][0] > indent:
                d[k], i = block(i, rows[i][0])
            else:
                d[k] = _scalar(v)
        return d, i

    if not rows: raise ValueError("空のファイルです")
    doc, i = block(0, rows[0][0])
    if i != len(rows): raise ValueError("読み取れない行: " + rows[i][1][:60])
    return doc


# ---- 検査 ----
class Report:
    def __init__(self): self.items = []
    def add(self, id_, level, label, detail=""): self.items.append(dict(id=id_, level=level, label=label, detail=str(detail)[:200]))
    def ok(self, id_, label, detail=""): self.add(id_, "ok", label, detail)
    def warn(self, id_, label, detail=""): self.add(id_, "warn", label, detail)
    def ng(self, id_, label, detail=""): self.add(id_, "ng", label, detail)
    def result(self):
        ng = sum(1 for x in self.items if x["level"] == "ng"); w = sum(1 for x in self.items if x["level"] == "warn")
        return dict(ok=ng == 0, summary="エラー %d・警告 %d・OK %d" % (ng, w, len(self.items) - ng - w), checks=self.items)


def _git(args, cwd):
    p = subprocess.run(["git"] + args, cwd=cwd, capture_output=True, text=True, timeout=60)
    return p.returncode, (p.stdout or "") + (p.stderr or "")


SITE_DIR = {"A": "asite", "B": "bsite", "C": "csite"}


def check_scope(rep, branch, name, base_ref, site="B"):
    # 依頼の定義と、全項目コピーの配備物 (Console が生成する) だけ
    prefixes = ("onboarding/%s/" % name, "dataproduct/dataproduct-%s/" % name, "sites/%s/%s/" % (SITE_DIR.get(site, "x"), name))
    prefix = prefixes[0]
    rc, out = _git(["fetch", "-q", "--depth=50", "origin", "+refs/heads/main:refs/remotes/origin/main"], branch)       # main との比較元を、ブランチ側に用意する (ブランチだけの clone でも、origin/main を作る)
    rc, mb = _git(["merge-base", base_ref, "HEAD"], branch)
    if rc != 0:
        rep.ng("scope", "変更が、依頼のディレクトリだけに収まる", "main との共通の祖先を見つけられません (比べられないので、止めます)")
        return
    rc, out = _git(["diff", "--name-only", mb.strip(), "HEAD"], branch)
    files = [x for x in out.splitlines() if x.strip()]
    outside = [f for f in files if not f.startswith(prefixes)]
    if rc != 0: rep.ng("scope", "変更が、依頼のディレクトリだけに収まる", "差分を取れません: " + out[:100])
    elif not files:
        rc2, head = _git(["rev-parse", "HEAD"], branch)
        if rc2 == 0 and head.strip() == mb.strip():
            # すでに main に取り込まれている (マージを、Sync より先にした)。範囲は、承認の前の検査 (同じコミット) で確かめ済み。
            # 承認の記録のコミットと、ブランチの先頭が同じことは、サイト側が、別に確かめる
            rep.warn("scope", "変更が、依頼のディレクトリだけに収まる", "すでに main に取り込まれています (範囲は、承認の前の検査で確認済み)")
        else: rep.ng("scope", "変更が、依頼のディレクトリだけに収まる", "変更がありません")
    elif outside: rep.ng("scope", "変更が、依頼のディレクトリだけに収まる", "範囲外: " + ", ".join(outside[:5]))
    else: rep.ok("scope", "変更が、依頼のディレクトリだけに収まる", "%d ファイル (%s)" % (len(files), ", ".join(prefixes)))


def check_product(rep, branch, a):
    path = Path(branch) / "onboarding" / a.name / "data-product.yaml"
    if not path.is_file():
        rep.ng("product_file", "data-product.yaml がある", "%s がありません" % path.relative_to(branch)); return
    try:
        d = parse_yaml(path.read_text(encoding="utf-8"))
    except Exception as e:
        rep.ng("product_file", "data-product.yaml を読める", str(e)); return
    rep.ok("product_file", "data-product.yaml を読める")
    md, sp = d.get("metadata") or {}, d.get("spec") or {}
    bad = []
    if d.get("kind") != "DataProduct": bad.append("kind")
    if md.get("name") != a.name or not NAME_RE.match(str(md.get("name"))): bad.append("名前が、依頼と違う")
    if not OWNER_RE.match(str(md.get("owner") or "")): bad.append("owner")
    if sp.get("visibility") not in VISIBILITY: bad.append("visibility")
    ins, outs = sp.get("inputs") or [], sp.get("outputs") or []
    i0, o0 = (ins[0] if ins and isinstance(ins[0], dict) else {}), (outs[0] if outs and isinstance(outs[0], dict) else {})
    if i0.get("topic") != a.source_topic: bad.append("元の Topic が、依頼 (%s) と違う" % a.source_topic)
    if str(i0.get("site")) != a.site: bad.append("サイトが、依頼 (%s) と違う" % a.site)
    if not OUT_RE.match(str(o0.get("topic") or "")): bad.append("出力 Topic")
    if o0.get("schema_compatibility") != a.compat or a.compat not in MODES: bad.append("互換性が、依頼 (%s) と違う" % a.compat)
    if bad: rep.ng("fields", "項目が、依頼と一致し、形式に合う", " / ".join(bad))
    else: rep.ok("fields", "項目が、依頼と一致し、形式に合う")
    pii = (sp.get("pii") or {}).get("contains_pii")
    if pii == "unknown": rep.warn("pii", "PII の有無が決まっている", "未確認のまま。承認の前に、人が決める")
    elif pii in ("yes", "no"): rep.ok("pii", "PII の有無が決まっている", pii)
    else: rep.ng("pii", "PII の有無が決まっている", "値が不正です")
    sla = sp.get("sla") or {}
    if sla.get("freshness_seconds") is None or sla.get("availability_percent") is None:
        rep.warn("sla", "SLA が決まっている", "未設定のまま。レビューで、人が決める")
    else:
        rep.ok("sla", "SLA が決まっている")


def _load_gen_deploy(main):
    spec = importlib.util.spec_from_file_location("main_gen_deploy", str(Path(main) / "release" / "gen_deploy.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def check_generated(rep, branch, main, a):
    """全項目コピーの配備物 (dataproduct/dataproduct-<名前>/) があるときだけ。main の生成器の出力と、一致すること (手で直した・古い生成器の出力を、止める)"""
    product = "dataproduct-%s" % a.name
    pdir = Path(branch) / "dataproduct" / product
    if not pdir.is_dir():
        rep.warn("generated", "全項目コピーの配備物が、生成器の出力と一致する", "配備物がありません (定義と雛形だけ。Sync しても、動くものはありません)"); return
    need = [pdir / "schema" / ("%s.avsc" % a.name), pdir / "flink" / ("%s-copy.sql" % a.name), pdir / "deploy" / "topics.yaml"]
    miss = [str(p.relative_to(branch)) for p in need if not p.is_file()]
    if miss:
        rep.ng("generated", "全項目コピーの配備物が、生成器の出力と一致する", "足りないファイル: " + ", ".join(miss)); return
    if not main or not (Path(main) / "release" / "gen_deploy.py").is_file():
        rep.warn("generated", "全項目コピーの配備物が、生成器の出力と一致する", "main の生成器が見つかりません (未確認)"); return
    try:
        gen = _load_gen_deploy(main).generate(product, [SITE_DIR[a.site]], topics=True, root=Path(branch))
    except BaseException as e:                  # SystemExit も含む
        rep.ng("generated", "全項目コピーの配備物が、生成器の出力と一致する", "生成器が失敗しました: %s" % str(e)[:100]); return
    diff = []
    for path, text in gen.items():
        rel = str(Path(path).relative_to(branch))
        if not Path(path).is_file(): diff.append(rel + " (無い)")
        elif Path(path).read_text(encoding="utf-8") != text: diff.append(rel + " (内容が違う)")
    if diff: rep.ng("generated", "全項目コピーの配備物が、生成器の出力と一致する", " / ".join(diff[:4]))
    else: rep.ok("generated", "全項目コピーの配備物が、生成器の出力と一致する", "%d ファイル" % len(gen))


def check_sensitive(rep, branch, name):
    hits = []
    for p in sorted((Path(branch) / "onboarding" / name).rglob("*")):
        if p.is_file():
            try: text = p.read_text(encoding="utf-8")
            except Exception:
                hits.append("%s: テキストとして読めない" % p.name); continue
            for rx, why in SENSITIVE:
                if rx.search(text): hits.append("%s: %s" % (p.name, why))
    if hits: rep.ng("sensitive", "認証情報・個人情報らしい値がない", " / ".join(hits[:4]))
    else: rep.ok("sensitive", "認証情報・個人情報らしい値がない")


def _get(url):
    with urllib.request.urlopen(url, timeout=15) as r:
        return json.loads(r.read())


def check_registry(rep, a):
    if not a.registry:
        rep.warn("registry", "元のスキーマが Registry にある", "Registry の URL がないため、未確認"); return
    reg = a.registry.rstrip("/")
    try:
        found = _get(reg + "/apis/registry/v2/search/artifacts?limit=500").get("artifacts", [])
    except Exception as e:
        rep.warn("registry", "元のスキーマが Registry にある", "Registry を読めません (未確認): %s" % str(e)[:80]); return
    ids = {x.get("id") for x in found}
    t = a.source_topic
    cand = [n + s for n in (t, t.replace("_", "-")) for s in ("-value", "")]
    aid = next((c for c in cand if c in ids), None)
    if not aid:
        rep.ng("registry", "元のスキーマが Registry にある", "%s が見つかりません" % (t + "-value")); return
    rule = None
    for url in ("%s/apis/registry/v2/groups/default/artifacts/%s/rules/COMPATIBILITY" % (reg, aid), reg + "/apis/registry/v2/admin/rules/COMPATIBILITY"):
        try: rule = _get(url).get("config"); break
        except Exception: continue
    if rule == a.compat: rep.ok("registry", "元のスキーマが Registry にあり、互換性ルールが依頼と同じ", "%s・%s" % (aid, rule))
    else: rep.ng("registry", "元のスキーマが Registry にあり、互換性ルールが依頼と同じ", "%s の適用中のルール: %s (依頼: %s)" % (aid, rule or "なし", a.compat))


def check_existing_gate(rep, branch, main):
    script = Path(main) / "tests" / "check_dataproducts.py"
    if not script.is_file():
        rep.warn("existing_gate", "既存のデータプロダクトの検査 (A〜L) が通る", "検査のスクリプトが見つかりません (未確認)"); return
    p = subprocess.run([sys.executable, "-I", str(script), "--root", str(branch), "--strict"], capture_output=True, text=True, timeout=300)
    last = [x for x in (p.stdout or "").strip().splitlines() if x.strip()][-1:] or [""]
    (rep.ok if p.returncode == 0 else rep.ng)("existing_gate", "既存のデータプロダクトの検査 (A〜L) が通る", last[0][:120])


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--branch", required=True); ap.add_argument("--main", default="")
    ap.add_argument("--name", required=True); ap.add_argument("--site", required=True)
    ap.add_argument("--source-topic", dest="source_topic", required=True); ap.add_argument("--compat", required=True)
    ap.add_argument("--registry", default=""); ap.add_argument("--base-ref", dest="base_ref", default="origin/main")
    a = ap.parse_args(argv)
    rep = Report()
    if not NAME_RE.match(a.name):
        rep.ng("name", "名前の形式", a.name[:60])
    else:
        check_scope(rep, a.branch, a.name, a.base_ref, a.site)
        check_product(rep, a.branch, a)
        check_sensitive(rep, a.branch, a.name)
        check_registry(rep, a)
        check_generated(rep, a.branch, a.main, a)
        if a.main: check_existing_gate(rep, a.branch, a.main)
    res = rep.result()
    for c in res["checks"]:
        print("[%s] %s %s" % ({"ok": "OK", "warn": "警告", "ng": "NG"}[c["level"]], c["label"], c["detail"]))
    print(json.dumps(res, ensure_ascii=False, separators=(",", ":")))
    return 0 if res["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
