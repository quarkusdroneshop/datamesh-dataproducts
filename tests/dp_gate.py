"""リリース可否の判定。

git の版 (base) と今の内容を比べて、プロダクトごとに、次のどれかを決める。
  unchanged  変更なし。Sync しない
  auto       他に影響しない変更だけ (項目の追加・ジョブの中身の変更)。品質ゲートを通れば、自動で Sync してよい
  manual     他のプロダクト・アプリ・利用者に影響しうる変更。OutOfSync のまま止めて、人が差分を見て Sync する
  blocked    検査のエラーがある、または、比べられない。Sync しない (人が直す)

「影響しうる変更」(manual) の例:
  Avro: 項目の削除・改名、型の変更、null 可への変更、enum の記号の変更、default の無い項目の追加
  トピック: 書くトピックの削除、Avro subject の変更
  Iceberg: 列の削除・型の変更。Trino のビューの変更・削除
  配備: Job・スクリプト・サイトの値・KafkaTopic の変更、新しいプロダクト

影響を受ける側 (他のプロダクトの Flink、アプリ、スキーマの複製) も、あわせて出す。
"""
import json
import re
import subprocess
import tempfile
from pathlib import Path

import check_dataproducts as C
import dp_types as T

LEVELS = ("unchanged", "auto", "manual", "blocked")
SEV_ORDER = {"additive": 0, "internal": 0, "notice": 1, "breaking": 2}


class GateError(Exception):
    pass


PRODUCTS_DIR = "dataproduct"      # プロダクトは、dataproduct/dataproduct-<名前>/ に置く (以前は、リポジトリの直下だった)


def norm_rel(rel):
    """dataproduct/dataproduct-x/... も、以前の dataproduct-x/... も、dataproduct-x/... にそろえる"""
    rel = str(rel)
    return rel[len(PRODUCTS_DIR) + 1:] if rel.startswith(PRODUCTS_DIR + "/") else rel


def product_of(rel):
    first = norm_rel(rel).split("/")[0]
    return first if first.startswith("dataproduct-") else None


def product_dirs(root):
    """プロダクトのディレクトリ (dataproduct/dataproduct-*)"""
    return sorted(p for p in (Path(root) / PRODUCTS_DIR).glob("dataproduct-*") if p.is_dir())


def norm_topic(topic):
    key = C.VAR_TOPICS.get(topic, topic)
    return C._strip_prefix(key)


def _git(root, *args):
    try:
        r = subprocess.run(["git", "-C", str(root), *args], capture_output=True, text=True, timeout=60, env=C.git_env())
    except Exception as e:  # noqa: BLE001
        raise GateError(f"git を実行できません: {e}")
    if r.returncode != 0:
        raise GateError(f"git {' '.join(args[:2])} に失敗: {r.stderr.strip()[:200]}")
    return r.stdout


# ───────────────────────── 読み取り ─────────────────────────
def analyze(root, repo_root=None):
    """検査 (check_dataproducts.run) を行い、読み取った内容と、検査の結果を返す"""
    C.run(root, repo_root, None, False, out=lambda *_: None)
    return {"model": dict(C.MODEL), "copies": {k: list(v) for k, v in C.COPIES.items()}, "records": list(C.records)}


def extract_base(root, base, dest):
    """base の版の、dataproduct-*/ の .sql / .avsc を、dest に書き出す。→ base に存在する、プロダクトの集合"""
    names = _git(root, "ls-tree", "-r", "--name-only", base).splitlines()
    products = set()
    for rel in names:
        p = product_of(rel)
        if not p:
            continue
        products.add(p)
        if rel.endswith((".sql", ".avsc")):
            text = _git(root, "show", f"{base}:./{rel}")
            out = Path(dest) / PRODUCTS_DIR / norm_rel(rel)      # 以前の置き場所 (dataproduct-x/) の版も、今の置き場所にそろえる
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text(text, encoding="utf-8")
    return products


def interface(an):
    """プロダクトごとの、外から見える面 (スキーマ・書くトピック・読むトピック・Iceberg の表・Trino のビュー)"""
    m = an["model"]
    res = {}

    def prod(p):
        return res.setdefault(p, {"schemas": {}, "published": {}, "consumed": {}, "topic_schema": {}, "iceberg": {}, "views": {}})

    for rel, sc in m.get("avros", {}).items():
        if product_of(rel):
            prod(product_of(rel))["schemas"][rel] = sc
    ts = m.get("table_schema", {})
    for f, name, topic, subject, sink, _derived in m.get("kafka_tables", []):
        p = product_of(f)
        if not p:
            continue
        key = norm_topic(topic)
        d = prod(p)
        if sink:
            d["published"][key] = subject
            if (f, name) in ts:
                d["topic_schema"][key] = ts[(f, name)]
        else:
            d["consumed"].setdefault(key, []).append((f, name))
    for f, stmts in m.get("iceberg", {}).items():
        p = product_of(f)
        if not p:
            continue
        for s in stmts:
            tc = C.typed_cols(s, "trino")
            if tc:
                prod(p)["iceberg"][tc[0]] = {c: (T.show(t) if t else "?") for c, t, comp in tc[1] if not comp}
    for f, stmts in m.get("trino", {}).items():
        p = product_of(f)
        if not p:
            continue
        for s in stmts:
            vm = re.match(r"\s*CREATE\s+(?:OR\s+REPLACE\s+)?VIEW\s+([\w.`]+)", s, re.I)
            if vm:
                prod(p)["views"][vm.group(1).replace("`", "")] = re.sub(r"\s+", " ", s).strip()
    return res


# ───────────────────────── Avro の差 ─────────────────────────
def nullable_map(schema):
    """項目のパス → null を許すか"""
    named = T.collect_named(schema)
    out = {}

    def walk(t, path, seen):
        if isinstance(t, str):
            if t in named and t not in seen:
                walk(named[t], path, seen + (t,))
        elif isinstance(t, list):
            for x in t:
                walk(x, path, seen)
        elif isinstance(t, dict):
            k = t.get("type")
            if k in ("record", "error"):
                for f in t.get("fields", []):
                    if "name" not in f:
                        continue
                    ft = f.get("type")
                    p = f"{path}.{f['name']}" if path else f["name"]
                    out[p] = isinstance(ft, list) and "null" in ft
                    walk(ft, p, seen + (t.get("name", ""),))
            elif k == "array":
                walk(t.get("items"), path + "[]", seen)
            elif k == "map":
                walk(t.get("values"), path + "{}", seen)
            elif isinstance(k, (dict, list)):
                walk(k, path, seen)

    walk(schema, "", ())
    return out


def _tree_changes(a, b, path, out):
    if a == b:
        return
    here = path or "(トップ)"
    if a[0] == "ROW" and b[0] == "ROW":
        fa, fb = dict(a[1]), dict(b[1])
        for n in fa:
            if n not in fb:
                out.append(("breaking", f"{path}.{n}".lstrip("."), "項目が削除された (または、改名された)"))
        for n in fb:
            if n not in fa:
                out.append(("additive", f"{path}.{n}".lstrip("."), "項目が追加された"))
        for n in fa:
            if n in fb:
                _tree_changes(fa[n], fb[n], f"{path}.{n}".lstrip("."), out)
    elif a[0] == "ENUM" and b[0] == "ENUM":
        gone = sorted(set(a[1]) - set(b[1]))
        new = sorted(set(b[1]) - set(a[1]))
        if gone:
            out.append(("breaking", here, f"enum の記号が削除された: {', '.join(gone)}"))
        if new:
            out.append(("notice", here, f"enum の記号が追加された: {', '.join(new)} (読む側の enum 定義の更新が、要りうる)"))
    elif a[0] == b[0] == "ARRAY":
        _tree_changes(a[1], b[1], path + "[]", out)
    elif a[0] == b[0] == "MAP":
        _tree_changes(a[2], b[2], path + "{}", out)
    else:
        out.append(("breaking", here, f"型が変わった: {T.show(a)} → {T.show(b)}"))


def avro_changes(old, new):
    """→ [(severity, パス, 内容)]。severity: additive | notice | breaking"""
    out = []
    _tree_changes(T.avro_tree(old, T.collect_named(old)), T.avro_tree(new, T.collect_named(new)), "", out)
    no, nn = nullable_map(old), nullable_map(new)
    for p in sorted(set(no) & set(nn)):
        if not no[p] and nn[p]:
            out.append(("breaking", p, "null を許す型に変わった (読む側に、null が届く)"))
    # 後方互換の違反 (default の無い項目の追加など)。上で、すでに破壊的と判定したものは、重ねない
    compat = [str(p) for p in T.avro_compat(new, old)]
    if compat and not any(o[0] == "breaking" for o in out):
        out.extend(("breaking", "", m) for m in compat)
    return out


# ───────────────────────── 差の集計 ─────────────────────────
def _empty():
    return {"schemas": {}, "published": {}, "consumed": {}, "topic_schema": {}, "iceberg": {}, "views": {}}


def _change(sev, kind, where, msg, topics=(), schema=None):
    return {"severity": sev, "kind": kind, "where": where, "message": msg, "topics": sorted(topics), "schema": schema}


def diff_product(p, old, new):
    """old / new: interface() の、プロダクトの 1 つ分 (無ければ None)"""
    ch = []
    if old is None and new is None:
        return ch
    if old is None:
        return [_change("notice", "product", p, "新しいプロダクト (初回のリリース。人が内容を見る)")]
    if new is None:
        return [_change("breaking", "product", p, "プロダクトが削除された")]
    # スキーマ
    for rel in sorted(set(old["schemas"]) | set(new["schemas"])):
        a, b = old["schemas"].get(rel), new["schemas"].get(rel)
        topics = {k for k, s in {**old["topic_schema"], **new["topic_schema"]}.items() if s == rel}
        if a is None:
            ch.append(_change("additive", "schema", rel, "新しいスキーマ", topics, rel))
        elif b is None:
            ch.append(_change("breaking", "schema", rel, "スキーマが削除された", topics, rel))
        elif C._norm_json(a) != C._norm_json(b):
            for sev, path, msg in avro_changes(a, b):
                ch.append(_change(sev, "schema", rel, f"{path}: {msg}" if path else msg, topics, rel))
    # 書くトピック
    for key in sorted(set(old["published"]) | set(new["published"])):
        a, b = old["published"].get(key, "-"), new["published"].get(key, "-")
        if key not in new["published"]:
            ch.append(_change("breaking", "topic", key, "書いていたトピックを、書かなくなった", {key}))
        elif key not in old["published"]:
            ch.append(_change("additive", "topic", key, "書くトピックが増えた", {key}))
        elif a != b:
            ch.append(_change("breaking", "topic", key, f"Avro subject が変わった: {a} → {b} (読む側が、スキーマを引けなくなる)", {key}))
    # Iceberg の表
    for t in sorted(set(old["iceberg"]) | set(new["iceberg"])):
        a, b = old["iceberg"].get(t), new["iceberg"].get(t)
        if a is None:
            ch.append(_change("additive", "iceberg", t, "新しい表"))
        elif b is None:
            ch.append(_change("breaking", "iceberg", t, "表が削除された"))
        else:
            for c in sorted(set(a) - set(b)):
                ch.append(_change("breaking", "iceberg", f"{t}.{c}", "列が削除された"))
            for c in sorted(set(b) - set(a)):
                ch.append(_change("additive", "iceberg", f"{t}.{c}", "列が追加された"))
            for c in sorted(set(a) & set(b)):
                if a[c] != b[c]:
                    ch.append(_change("breaking", "iceberg", f"{t}.{c}", f"型が変わった: {a[c]} → {b[c]}"))
    # Trino のビュー (利用者に公開する面)
    for v in sorted(set(old["views"]) | set(new["views"])):
        a, b = old["views"].get(v), new["views"].get(v)
        if a is None:
            ch.append(_change("additive", "view", v, "新しいビュー"))
        elif b is None:
            ch.append(_change("breaking", "view", v, "ビューが削除された"))
        elif a != b:
            ch.append(_change("notice", "view", v, "ビューの定義が変わった (利用者の結果が、変わりうる。人が見る)"))
    return ch


def impacted(p, changes, new_ifaces, copies):
    """変更の影響を受ける側 (他のプロダクトの Flink、アプリ、スキーマの複製、Trino の利用者)"""
    out, seen = [], set()
    risky = [c for c in changes if c["severity"] in ("breaking", "notice")]
    keys = {k for c in risky for k in c["topics"]}
    for other, d in sorted(new_ifaces.items()):
        if other == p:
            continue
        for key in sorted(keys & set(d["consumed"])):
            for f, name in d["consumed"][key]:
                e = ("flink", other, f, name, key)
                if e not in seen:
                    seen.add(e)
                    out.append({"kind": "flink", "product": other, "where": f, "table": name, "topic": key})
    for key in sorted(keys & {norm_topic(t) for t in C.APP_TOPICS_CONSUMED}):
        out.append({"kind": "app", "topic": key, "where": "APP_TOPICS_CONSUMED (アプリ・Debezium が読む)"})
    for c in risky:
        if c["schema"]:
            for copy in copies.get(c["schema"], []):
                e = ("copy", copy)
                if e not in seen:
                    seen.add(e)
                    out.append({"kind": "copy", "where": copy, "schema": c["schema"]})
        if c["kind"] in ("iceberg", "view"):
            e = ("trino", p)
            if e not in seen:
                seen.add(e)
                out.append({"kind": "trino", "where": f"Trino の dataproducts.* ビューの利用者 (BI・RHDH・AI Agent)。{p}"})
    return out


def changed_files(root, base):
    return [x for x in _git(root, "diff", "--name-only", "--relative", base, "--", ".").splitlines() if x]


def classify_files(files, deploy_products, site=None):
    """変更ファイル → {プロダクト: {"deploy": [...], "job": [...], "interface": [...]}}"""
    res = {}

    def add(p, kind, f):
        res.setdefault(p, {"deploy": [], "job": [], "interface": []})[kind].append(f)

    for f in files:
        parts = norm_rel(f).split("/")
        if parts[0] == "release":
            for p in deploy_products:
                add(p, "deploy", f)
        elif parts[0] == "sites" and len(parts) >= 3:
            if site and parts[1] != site:
                continue            # 別のサイトの値の変更は、このサイトのリリースに関係しない
            add(f"dataproduct-{parts[2]}", "deploy", f)
        elif parts[0].startswith("dataproduct-"):
            p = parts[0]
            if len(parts) > 1 and (parts[1] == "deploy" or parts[1] == "kustomization.yaml"):
                add(p, "deploy", f)
            elif len(parts) > 1 and parts[1] == "flink":
                add(p, "job", f)
            elif len(parts) > 1 and parts[1] in ("schema", "iceberg", "trino"):
                add(p, "interface", f)
    return res


def applications(root, product, site=None):
    short = product.removeprefix("dataproduct-")
    return sorted({f"datamesh-{short}" for d in (Path(root) / "sites").glob(f"{site or '*'}/{short}/kustomization.yaml")})   # サイトは、名前に入れない (クラスタが決める)


def site_products(root, site):
    """sites/<site>/<プロダクト>/kustomization.yaml がある、dataproduct-* の集合 (そのサイトに配備するプロダクト)"""
    return {f"dataproduct-{d.parent.name}" for d in (Path(root) / "sites" / site).glob("*/kustomization.yaml")}


def blocks_site(where, keep):
    """検査のエラーが、このサイトのリリースを止めるか。プロダクトに分けられないもの (共通) は、止める側に倒す"""
    p = product_of(where)
    return p is None or p in keep


REMOVAL_MARKS = ("項目が削除された", "スキーマが削除された")


def removals(changes):
    """項目の削除と改名 (G-02)。人の判断では通さず、止める。必要なら、新しい版を並行して公開する"""
    return [c for c in changes if c["kind"] == "schema" and c["severity"] == "breaking" and any(m in c["message"] for m in REMOVAL_MARKS)]


def evaluate(root, repo_root, base, strict=True, site=None, contracts=None):
    """→ 判定の結果 (dict)。git が使えない・base が無いときは、GateError"""
    root = Path(root)
    if not base:
        raise GateError("--base が、必要です")
    head = analyze(root, repo_root)
    head_iface = interface(head)
    with tempfile.TemporaryDirectory(prefix="dpgate-") as tmp:
        base_products = extract_base(root, base, tmp)
        base_an = analyze(Path(tmp), Path(tmp))
    base_iface = interface(base_an)
    keep = None
    if site:
        # このサイトに配備するプロダクト (今の版と、比べる版の両方。サイトから外された・消されたものも、見落とさない)
        keep = site_products(root, site)
        for rel in _git(root, "ls-tree", "-r", "--name-only", base).splitlines():
            parts = rel.split("/")
            if len(parts) >= 4 and parts[0] == "sites" and parts[1] == site and parts[3] == "kustomization.yaml":
                keep.add(f"dataproduct-{parts[2]}")
    deploy_products = sorted(p.name for p in product_dirs(root) if (p / "deploy" / "jobs.yaml").exists() and (keep is None or p.name in keep))
    files = changed_files(root, base)
    by_file = classify_files(files, deploy_products, site)
    errors = [r for r in head["records"] if r[0] == "error" or (strict and r[0] == "warn")]
    all_products = sorted({p.name for p in product_dirs(root)} | base_products)
    other_site = sorted(set(all_products) - keep) if keep is not None else []
    if keep is not None:
        all_products = [p for p in all_products if p in keep]
    result = {"base": base, "strict": strict, "site": site, "other_site_products": other_site, "changed_files": len(files),
              "checker": {"errors": sum(1 for r in head["records"] if r[0] == "error"), "warnings": sum(1 for r in head["records"] if r[0] == "warn")},
              "products": {}}
    for p in all_products:
        existed = p in base_products
        exists = (root / PRODUCTS_DIR / p).is_dir()
        changes = diff_product(p, base_iface.get(p, _empty()) if existed else None, head_iface.get(p, _empty()) if exists else None)
        if existed and not exists:
            changes = [_change("breaking", "product", p, "プロダクトが削除された")]
        files_p = by_file.get(p, {"deploy": [], "job": [], "interface": []})
        if files_p["deploy"]:
            fs = sorted(files_p["deploy"])
            changes.append(_change("notice", "deploy", "配備の定義",
                                   f"Job・スクリプト・サイトの値・KafkaTopic が変わった ({len(fs)} ファイル: {', '.join(Path(x).name for x in fs[:3])}{' ほか' if len(fs) > 3 else ''})。人が見る"))
        if files_p["job"] and not any(c["kind"] != "deploy" and c["severity"] in ("breaking", "notice") for c in changes):
            changes.append(_change("internal", "job", "Flink ジョブ", f"中身が変わった ({', '.join(Path(x).name for x in sorted(files_p['job'])[:3])})。書くトピックと、スキーマは同じ"))
        touched = bool(changes) or any(files_p.values()) or (exists != existed)
        perr = [r for r in errors if product_of(r[2]) == p or product_of(r[2]) is None]
        if not touched:
            level, reasons = "unchanged", []
        elif perr:
            level = "blocked"
            reasons = [f"検査のエラー [{r[1]}] {r[2]}: {r[3]}"[:240] for r in perr[:5]]
        elif removals(changes):
            level = "blocked"
            reasons = [f"{c['where']}: {c['message']} (公開できません。新しい版を並行して公開します)" for c in removals(changes)][:8]
        elif any(SEV_ORDER[c["severity"]] >= 1 for c in changes):
            level = "manual"
            reasons = [f"{c['where']}: {c['message']}" for c in changes if SEV_ORDER[c["severity"]] >= 1][:8]
        else:
            level, reasons = "auto", []
        # G-01: 変更して公開するプロダクトに、契約・所有者・品質条件があるか
        if contracts and exists and level != "unchanged":
            lack = contracts(p)
            if lack:
                reasons = [f"契約の検査: {m}" for m in lack] + (reasons if level == "blocked" else [])
                level = "blocked"
        result["products"][p] = {
            "level": level, "release_ok": level in ("auto", "unchanged"), "reasons": reasons,
            "changes": changes, "impact": impacted(p, changes, head_iface, head["copies"]) if level != "unchanged" else [],
            "applications": applications(root, p, site),
        }
    levels = {v["level"] for v in result["products"].values()}
    result["decision"] = ("blocked" if "blocked" in levels else "manual" if "manual" in levels else "auto" if "auto" in levels else "unchanged")
    result["release_ok"] = result["decision"] in ("auto", "unchanged")
    result["auto_sync"] = sorted(a for v in result["products"].values() if v["level"] == "auto" for a in v["applications"])
    result["hold"] = sorted(a for v in result["products"].values() if v["level"] in ("manual", "blocked") for a in v["applications"])
    return result


def _clean(text, limit=200):
    """注釈に入れる文字列: 引用符・バックスラッシュ・制御文字を取り除く (Task が、JSON に埋めるため)"""
    return re.sub(r'["\\\x00-\x1f]', " ", str(text))[:limit].strip()


def write_text_outputs(outdir, result):
    """Task (dataproducts-release) が、JSON を読まずに済むよう、平文で書く。
      release-auto-sync   自動で Sync してよい Application (1 行に 1 つ)
      release-hold        人の判断・止める Application: <名前>\t<manual|blocked>\t<理由>"""
    outdir = Path(outdir)
    outdir.mkdir(parents=True, exist_ok=True)
    (outdir / "release-auto-sync").write_text("".join(f"{a}\n" for a in result.get("auto_sync", [])), encoding="utf-8")
    lines = []
    for v in result.get("products", {}).values():
        if v["level"] in ("manual", "blocked"):
            reason = _clean("; ".join(v["reasons"][:3]) or v["level"])
            lines += [f"{a}\t{v['level']}\t{reason}\n" for a in v["applications"]]
    (outdir / "release-hold").write_text("".join(lines), encoding="utf-8")


def write_json(path, result):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    return path
