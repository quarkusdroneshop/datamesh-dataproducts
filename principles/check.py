#!/usr/bin/env python3
"""Data Mesh の原則に反していないかを、リポジトリから調べる (読み取りだけ。クラスターには接続しない)。

  python3 principles/check.py --repos <quarkusdroneshop-* と datamesh-console を並べたフォルダー>
  python3 principles/check.py --repos ... --before 2026-12-25    # その日より前のコードで調べる

各リポジトリは、手元の作業中の内容ではなく、origin の既定のブランチを読む (先に git fetch しておく)。
終了コード: 違反があれば 1、なければ 0 (要確認だけなら 0)。
認めた例外は principles/exceptions.json に、{"app", "topic", "reason"} で書く。

調べられないもの: デプロイ時の環境変数での上書き、コードの中で組み立てる接続先、
原則3 (運用) と原則4 (クラスターの公開状態)。
"""
import argparse
import importlib.util
import json
import re
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
# products.json の apps に無いアプリのドメイン
MORE_DOMAINS = {"production-control": "production", "factory": "manufacturing"}
# products.json のアプリの ID と、リポジトリ名が違うもの
REPOS = {"homeoffice-backend": "homeoffice"}
CHANNEL = re.compile(r"^(?:%prod\.)?mp\.messaging\.(incoming|outgoing)\.([\w-]+)\.([\w.-]+)$")
REST = re.compile(r"^(?:%prod\.)?(?:[\w.$\"-]+/mp-rest/url|quarkus\.rest-client\.[\w.\"-]+\.url)$")


def settings(text):
    """application.properties の、本番で使う値。%prod の指定が、指定なしより優先する。"""
    plain, prod = {}, {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = (x.strip() for x in line.split("=", 1))
        value = re.sub(r"\$\{[^}:]+:([^}]*)\}", r"\1", value)
        if key.startswith("%prod."):
            prod[key[6:]] = value
        elif not key.startswith("%"):
            plain[key] = value
    return {**plain, **prod}


def connections(text):
    """([(incoming|outgoing, トピック)], [(設定名, REST の接続先)])"""
    conf, channels, rest = settings(text), {}, []
    for key, value in conf.items():
        if m := CHANNEL.match(key):
            channels.setdefault((m[1], m[2]), {})[m[3]] = value
        elif REST.match(key) and not re.search(r"//(localhost|127\.0\.0\.1)", value):
            rest.append((key, value))
    topics = []
    for (direction, name), c in sorted(channels.items()):
        if c.get("enabled") == "false" or ("topic" not in c and c.get("connector") != "smallrye-kafka"):
            continue
        for topic in c.get("topic", name).split(","):
            topics.append((direction, re.sub(r"^shop-[abc]site\.", "", topic.strip())))
    return sorted(set(topics)), rest


def check_connections(apps, domains, owners, exceptions):
    """原則1。apps: {アプリ: application.properties の内容}、owners: {データプロダクトのトピック: 所有ドメイン}"""
    found, parsed = [], {app: connections(text) for app, text in apps.items()}
    writers = {}
    for app, (topics, _) in parsed.items():
        for direction, topic in topics:
            if direction == "outgoing":
                writers.setdefault(topic, set()).add(app)
    allowed = {(e["app"], e["topic"]): e["reason"] for e in exceptions}

    def add(level, app, topic, text):
        if (app, topic) in allowed:
            level, text = "例外", f"{text} → {allowed[(app, topic)]}"
        found.append((level, app, f"{topic}: {text}"))

    for app, (topics, rest) in sorted(parsed.items()):
        mine = domains.get(app)
        for direction, topic in topics:
            if topic.endswith(".dlq") or topic == "unused":
                continue
            product = topic in owners or topic.startswith("dataproduct-")
            if topic.startswith(("request-", "response-")):
                add("要確認", app, topic, "指示と返事のトピック。原則に含めるかは未定")
            elif product:
                if direction != "outgoing":
                    continue
                if topic not in owners:
                    add("要確認", app, topic, "データプロダクトの名前だが、products.json の出力に無いトピックに書いている")
                elif owners[topic] != mine:
                    add("違反", app, topic, f"他のドメイン ({owners[topic]}) のデータプロダクトに書いている")
            elif direction == "incoming":
                others = sorted(w for w in writers.get(topic, ()) if domains.get(w) != mine)
                if others:
                    add("違反", app, topic, f"他のドメインの生トピックを読んでいる (書き手: {', '.join(others)})")
                elif topic not in writers:
                    add("要確認", app, topic, "生トピックを読んでいるが、書き手が分からない")
        for key, url in rest:
            add("要確認", app, key, f"REST の接続先がある ({url})。他のドメインの API でないか確認する")
    return found


API_ENV = re.compile(r'getenv\(\)?[^"\n]*"(\w+_API_URL)"|getenv\("(\w+_API_URL)"')


def check_code(app, java):
    """原則1。Java の中で読む、API の接続先の環境変数 (設定ファイルに現れない呼び出し)。"""
    names = sorted({a or b for a, b in API_ENV.findall(java)})
    return [("要確認", app, f"{n}: コードが API の接続先を読んでいる。他のドメインの API でないか確認する") for n in names]


def git_java(repo, before=None):
    """git_show と同じ版の、getenv を含む行。"""
    ref = "origin/HEAD"
    if before:
        r = subprocess.run(["git", "-C", str(repo), "rev-list", "-1", f"--before={before} 00:00", ref], capture_output=True, text=True)
        ref = r.stdout.strip()
    if not ref:
        return ""
    return subprocess.run(["git", "-C", str(repo), "grep", "-h", "getenv", ref, "--", "src/main/java"], capture_output=True, text=True).stdout


def check_catalog(root, products):
    """原則2。products.json のデータプロダクトに、契約と .avsc があるか。"""
    spec = importlib.util.spec_from_file_location("coverage_tool", root / "metadata" / "coverage.py")
    tool = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(tool)
    found = []
    for p in products:
        pid = p["id"]
        folder = tool.FOLDERS.get(pid, pid)
        path = root / "metadata" / "contracts" / f"{folder}.json"
        if not path.exists():
            path = root / "metadata" / "contracts" / f"{pid}.json"
        if not tool.with_schema(root / "dataproduct", [pid]):
            found.append(("違反", pid, "スキーマ (.avsc) が無い"))
        if not path.exists():
            found.append(("違反", pid, "データ契約が無い"))
            continue
        contract = json.loads(path.read_text(encoding="utf-8"))
        empty = [label for label, filled in tool.ITEMS.values() if not filled(contract)]
        if empty:
            found.append(("要確認", pid, f"契約に {', '.join(empty)} が無い"))
    return found


def git_show(repo, path, before=None):
    """origin の既定のブランチ (before があれば、その日より前の最後のコミット) のファイル。無ければ None。"""
    def git(*args):
        r = subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True)
        return r.stdout if r.returncode == 0 else None

    ref = "origin/HEAD"
    if before:
        ref = (git("rev-list", "-1", f"--before={before} 00:00", ref) or "").strip()
    return git("show", f"{ref}:{path}") if ref else None


def main(argv=None):
    args = argparse.ArgumentParser()
    args.add_argument("--repos", required=True)
    args.add_argument("--before", help="YYYY-MM-DD")
    a = args.parse_args(argv)
    base = Path(a.repos)
    text = git_show(base / "datamesh-console", "products.json", a.before)
    if not text:
        sys.exit("datamesh-console の products.json が読めません")
    model = json.loads(text)
    domains = {**MORE_DOMAINS, **{x["id"]: x["domain"] for x in model["apps"] if x.get("domain")}}
    owners = {o: p["domain"] for p in model["products"] for o in p.get("outputs", [])}
    apps, missing, code = {}, [], []
    for app in sorted(domains):
        conf = git_show(base / f"quarkusdroneshop-{REPOS.get(app, app)}", "src/main/resources/application.properties", a.before)
        if conf is None:
            missing.append(app)
        else:
            apps[app] = conf
            code += check_code(app, git_java(base / f"quarkusdroneshop-{REPOS.get(app, app)}", a.before))
    exceptions = json.loads((HERE / "exceptions.json").read_text(encoding="utf-8"))
    results = {
        "原則1: データプロダクト経由の連携": check_connections(apps, domains, owners, exceptions) + code,
        "原則2: メタデータ (今のファイル)": check_catalog(HERE.parent, model["products"]),
    }
    violations = 0
    for title, found in results.items():
        print(f"\n## {title}")
        for level in ("違反", "要確認", "例外"):
            for lv, name, message in found:
                if lv == level:
                    print(f"  [{level}] {name}: {message}")
        violations += sum(lv == "違反" for lv, _, _ in found)
        if not found:
            print("  問題なし")
    if missing:
        print(f"\n調べていないアプリ (設定が読めない): {', '.join(missing)}")
    print(f"\n違反 {violations} 件 (原則3、4 は、この版では調べません)")
    return 1 if violations else 0


if __name__ == "__main__":
    sys.exit(main())
