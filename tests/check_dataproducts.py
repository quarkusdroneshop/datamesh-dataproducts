#!/usr/bin/env python3
"""データプロダクトの静的な検査 (クラスタにも、ネットワークにも、触れない。標準ライブラリだけで動く)。

検査の内容:
  A. Avro スキーマ (*.avsc): JSON として読める、型・名前・enum・default が正しい、
     null を含む union (任意の項目) に default がある (BACKWARD 互換のため)
  B. SQL (*.sql): かっこ・引用符が閉じている、文が ; で終わる、${変数} が既知のものだけ
  C. Flink のジョブ: INSERT 先と FROM/JOIN の表が、同じファイルで定義されている
  D. Flink の Avro シンク ⇔ Avro スキーマ: 列が、スキーマの項目と一致し、必須の項目が欠けていない
  E. Iceberg の DDL ⇔ Trino のビュー: ビューが読む表と、列が、DDL にある
  F. Flink の Iceberg シンクへの INSERT 先が、Iceberg の DDL にある

使い方:  python3 tests/check_dataproducts.py [--root <dir>] [--strict]
  終了コード: 0 = 問題なし / 1 = エラーあり (--strict では、警告も、エラー扱い)
"""
import argparse
import json
import re
import sys
from pathlib import Path

# SQL の中で使ってよい ${変数}。投入時に envsubst で埋める (ocpdeploy.sh)。増やすときは、ここに足す
KNOWN_VARS = {
    "KAFKA_BOOTSTRAP_URLS", "APICURIO_REGISTRY_URL", "ICEBERG_REST_CATALOG_URL",
    "ORDERS_IN_TOPIC", "ORDERS_UP_TOPIC", "EIGHTY_SIX_TOPIC",
    "ORDER_EVENTS_TOPIC", "ORDER_EVENTS_REGISTRY_URL",
    "INVENTORY_EVENTS_TOPIC", "INVENTORY_EVENTS_REGISTRY_URL",
}
# 対応する .avsc を持たない、派生のトピックの表 (Flink が作り、Apicurio に subject だけを登録する)。--strict で警告にしない
DERIVED_TABLES = {"component_stock_current"}
SQL_START = {"CREATE", "INSERT", "SET", "USE", "DROP", "ALTER", "BEGIN", "END", "EXECUTE", "WITH", "SELECT", "RESET", "ADD"}
AVRO_PRIMITIVES = {"null", "boolean", "int", "long", "float", "double", "bytes", "string"}

errors, warnings = [], []


def err(where, msg):
    errors.append(f"{where}: {msg}")


def warn(where, msg):
    warnings.append(f"{where}: {msg}")


# ───────────────────────── Avro ─────────────────────────
def check_avro(path, rel):
    try:
        schema = json.loads(path.read_text(encoding="utf-8"))
    except Exception as e:  # noqa: BLE001
        err(rel, f"JSON として読めません: {e}")
        return None
    names = set()

    def walk(t, ctx, ns):
        if isinstance(t, str):
            if t not in AVRO_PRIMITIVES and t not in names and "." not in t:
                err(rel, f"{ctx}: 未定義の型 '{t}'")
            return
        if isinstance(t, list):
            if len(t) != len(set(json.dumps(x, sort_keys=True) for x in t)):
                err(rel, f"{ctx}: union に、同じ型が重複しています")
            for x in t:
                walk(x, ctx, ns)
            return
        if not isinstance(t, dict):
            err(rel, f"{ctx}: 型の書き方が不正です: {t!r}")
            return
        kind = t.get("type")
        if kind in ("record", "error"):
            nm = t.get("name")
            if not nm:
                err(rel, f"{ctx}: record に name がありません")
                return
            full = nm if "." in nm else f"{t.get('namespace', ns)}.{nm}" if t.get("namespace", ns) else nm
            if full in names:
                err(rel, f"{ctx}: 名前 '{full}' が重複しています")
            names.add(full)
            names.add(nm)
            fields = t.get("fields")
            if not isinstance(fields, list) or not fields:
                err(rel, f"{full}: fields が、ありません")
                return
            seen = set()
            for f in fields:
                fname = f.get("name")
                if not fname:
                    err(rel, f"{full}: name の無い項目があります")
                    continue
                if fname in seen:
                    err(rel, f"{full}.{fname}: 項目名が重複しています")
                seen.add(fname)
                ft = f.get("type")
                walk(ft, f"{full}.{fname}", t.get("namespace", ns))
                if isinstance(ft, list) and "null" in ft and "default" not in f:
                    err(rel, f"{full}.{fname}: null を含む union (任意の項目) に default がありません。BACKWARD 互換にならない")
                if isinstance(ft, list) and "default" in f and f["default"] is None and ft and ft[0] != "null":
                    err(rel, f"{full}.{fname}: default が null なのに、union の先頭が null ではありません")
                if "default" in f and not isinstance(ft, list):
                    check_default(f["default"], ft, f"{full}.{fname}")
        elif kind == "enum":
            nm = t.get("name")
            syms = t.get("symbols")
            if not nm:
                err(rel, f"{ctx}: enum に name がありません")
            else:
                if nm in names:
                    err(rel, f"{ctx}: enum '{nm}' が重複して定義されています")
                names.add(nm)
            if not syms or len(syms) != len(set(syms)):
                err(rel, f"{nm}: symbols が空、または重複しています")
        elif kind == "array":
            walk(t.get("items"), f"{ctx}[]", ns)
        elif kind == "map":
            walk(t.get("values"), f"{ctx}{{}}", ns)
        elif kind in AVRO_PRIMITIVES or isinstance(kind, (dict, list)):
            walk(kind, ctx, ns)
        elif kind == "fixed":
            if "size" not in t:
                err(rel, f"{ctx}: fixed に size がありません")
        else:
            err(rel, f"{ctx}: 不明な type '{kind}'")

    def check_default(d, t, ctx):
        base = t if isinstance(t, str) else (t.get("type") if isinstance(t, dict) else None)
        bad = ((base == "string" and not isinstance(d, str)) or
               (base in ("int", "long") and (not isinstance(d, int) or isinstance(d, bool))) or
               (base in ("float", "double") and not isinstance(d, (int, float))) or
               (base == "boolean" and not isinstance(d, bool)) or
               (base == "null" and d is not None))
        if bad:
            err(rel, f"{ctx}: default {d!r} が、型 '{base}' に合いません")

    walk(schema, "(root)", schema.get("namespace", "") if isinstance(schema, dict) else "")
    if isinstance(schema, dict) and schema.get("type") == "record" and not schema.get("namespace"):
        warn(rel, "namespace が、ありません")
    return schema


def avro_top_fields(schema):
    """トップの record の、{項目名: 必須か (default が無い)}"""
    if not isinstance(schema, dict) or schema.get("type") != "record":
        return {}
    return {f["name"]: ("default" not in f) for f in schema.get("fields", []) if "name" in f}


# ───────────────────────── SQL ─────────────────────────
def strip_comments(sql):
    out, i, n, q = [], 0, len(sql), None
    while i < n:
        c = sql[i]
        if q:
            out.append(c)
            if c == q:
                if i + 1 < n and sql[i + 1] == q:  # '' のエスケープ
                    out.append(sql[i + 1]); i += 1
                else:
                    q = None
        elif c in ("'", '"', "`"):
            q = c; out.append(c)
        elif sql.startswith("--", i):
            while i < n and sql[i] != "\n":
                i += 1
            continue
        elif sql.startswith("/*", i):
            j = sql.find("*/", i + 2)
            i = n if j < 0 else j + 2
            continue
        else:
            out.append(c)
        i += 1
    return "".join(out), q


def split_statements(sql):
    stmts, cur, q = [], [], None
    for i, c in enumerate(sql):
        if q:
            cur.append(c)
            if c == q:
                q = None
        elif c in ("'", '"', "`"):
            q = c; cur.append(c)
        elif c == ";":
            stmts.append("".join(cur).strip()); cur = []
        else:
            cur.append(c)
    tail = "".join(cur).strip()
    return [s for s in stmts if s], tail


def mask_strings(s):
    return re.sub(r"'(?:[^']|'')*'|\"[^\"]*\"|`[^`]*`", "''", s)


def check_sql(path, rel):
    raw = path.read_text(encoding="utf-8")
    text, open_q = strip_comments(raw)
    if open_q:
        err(rel, f"引用符 {open_q} が閉じていません")
    for v in set(re.findall(r"\$\{([A-Za-z0-9_]+)\}", text)):
        if v not in KNOWN_VARS:
            err(rel, f"未知の変数 ${{{v}}} (KNOWN_VARS に無い。typo か、投入側が未対応)")
    stmts, tail = split_statements(text)
    if tail:
        err(rel, f"最後の文が ; で終わっていません: {tail[:60]!r}")
    if not stmts:
        err(rel, "SQL の文が、1 つもありません")
    for s in stmts:
        m = mask_strings(s)
        if m.count("(") != m.count(")"):
            err(rel, f"かっこの数が合いません: {s[:70]!r}")
        if m.count("<") < m.count(">") - m.count("->") - m.count(">="):
            pass
        kw = re.match(r"\s*([A-Za-z]+)", s)
        if not kw or kw.group(1).upper() not in SQL_START:
            err(rel, f"文の先頭が、想定外です: {s[:60]!r}")
    return stmts


def split_top(s, sep=","):
    out, depth, cur, q = [], 0, [], None
    for c in s:
        if q:
            cur.append(c)
            if c == q:
                q = None
            continue
        if c in ("'", '"', "`"):
            q = c; cur.append(c); continue
        if c in "(<":
            depth += 1
        elif c in ")>":
            depth -= 1
        if c == sep and depth == 0:
            out.append("".join(cur).strip()); cur = []
        else:
            cur.append(c)
    if "".join(cur).strip():
        out.append("".join(cur).strip())
    return out


def parse_create_table(stmt):
    """CREATE TABLE [IF NOT EXISTS] name ( cols ) [WITH (...)] → (name, [列名], {WITH の設定})"""
    m = re.match(r"\s*CREATE\s+(?:TEMPORARY\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([\w.`]+)\s*\(", stmt, re.I)
    if not m:
        return None
    name = m.group(1).replace("`", "")
    i, depth = m.end(), 1
    while i < len(stmt) and depth:
        if stmt[i] == "(":
            depth += 1
        elif stmt[i] == ")":
            depth -= 1
        i += 1
    body, rest = stmt[m.end():i - 1], stmt[i:]
    cols = []
    for item in split_top(body):
        first = re.match(r"`?([A-Za-z_][\w]*)`?", item)
        if not first or first.group(1).upper() in ("WATERMARK", "PRIMARY", "CONSTRAINT", "UNIQUE"):
            continue
        meta = re.search(r"\bMETADATA\b|\bAS\b\s", item[len(first.group(0)):], re.I)
        cols.append((first.group(1), bool(meta)))
    opts = dict((k.lower(), v) for k, v in re.findall(r"'([^']+)'\s*=\s*'((?:[^']|'')*)'", rest))
    w = re.search(r"\bWITH\s*\(", rest, re.I)
    if w:  # Trino の WITH (format = 'PARQUET', ...)
        for k, v in re.findall(r"(\w+)\s*=\s*'((?:[^']|'')*)'", rest[w.end():]):
            opts.setdefault(k.lower(), v)
    return name, cols, opts


# ───────────────────────── 本体 ─────────────────────────
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default=str(Path(__file__).resolve().parent.parent))
    ap.add_argument("--strict", action="store_true", help="警告も、エラーとして扱う")
    a = ap.parse_args()
    root = Path(a.root)
    files = lambda pat: sorted(p for p in root.rglob(pat) if ".git" not in p.parts and "tests" not in p.parts)  # noqa: E731
    rel = lambda p: str(p.relative_to(root))  # noqa: E731

    # A. Avro
    avros = {}
    for p in files("*.avsc"):
        s = check_avro(p, rel(p))
        if s is not None:
            avros[rel(p)] = s

    # B. SQL (全部) と、種類ごとの整理
    flink, iceberg, trino = {}, {}, {}
    for p in files("*.sql"):
        stmts = check_sql(p, rel(p))
        kind = p.parent.name
        {"flink": flink, "iceberg": iceberg, "trino": trino}.get(kind, {}).__setitem__(rel(p), stmts)
        if kind not in ("flink", "iceberg", "trino"):
            warn(rel(p), f"想定外の置き場所です ({kind}/)。flink/ iceberg/ trino/ のどれかに置く")

    # Iceberg の表 (全プロダクト共通。Trino のビューが、他のプロダクトの表を読むため)
    ice_tables = {}
    for f, stmts in iceberg.items():
        for s in stmts:
            t = parse_create_table(s)
            if t:
                ice_tables[t[0].split(".")[-1]] = ([c for c, _ in t[1]], f)
    if not ice_tables:
        err("iceberg/", "Iceberg の表が、1 つも見つかりません")

    # C/D/F. Flink
    avro_fields = {k: avro_top_fields(v) for k, v in avros.items()}
    for f, stmts in flink.items():
        tables, cols_of, kafka_avro = set(), {}, []
        for s in stmts:
            t = parse_create_table(s)
            if t:
                tables.add(t[0].split(".")[-1]); cols_of[t[0].split(".")[-1]] = t
                if "avro" in t[2].get("value.format", "") or "avro" in t[2].get("format", ""):
                    kafka_avro.append(t)
        for s in stmts:
            vm = re.match(r"\s*CREATE\s+(?:TEMPORARY\s+)?VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?([\w`]+)", s, re.I)
            if vm:
                tables.add(vm.group(1).replace("`", ""))
        inserted = set()
        for s in stmts:
            for tgt in re.findall(r"\bINSERT\s+(?:INTO|OVERWRITE)\s+([\w.`]+)", s, re.I):
                inserted.add(tgt.replace("`", "").split(".")[-1])
        for s in stmts:
            cte = set(re.findall(r"\bWITH\s+(\w+)\s+AS\b|,\s*(\w+)\s+AS\s*\(", s, re.I))
            cte = {x for pair in cte for x in pair if x}
            for tgt in re.findall(r"\bINSERT\s+(?:INTO|OVERWRITE)\s+([\w.`]+)", s, re.I):
                short = tgt.replace("`", "").split(".")[-1]
                if "." in tgt and short in ice_tables:
                    pass
                elif short not in tables:
                    if "." in tgt:
                        err(f, f"INSERT 先 '{tgt}' が、Iceberg の DDL (iceberg/*.sql) にありません")
                    else:
                        err(f, f"INSERT 先 '{tgt}' が、このファイルで CREATE TABLE されていません")
            ms = mask_strings(s)
            for mm in re.finditer(r"\b(?:FROM|JOIN)\s+([A-Za-z_][\w.`]*)", ms, re.I):
                if ms[mm.end():].lstrip().startswith("("):
                    continue  # 関数 (TABLE(...) など)
                nm = mm.group(1).replace("`", "")
                if "." in nm or nm in tables or nm in cte or nm.upper() in ("TABLE", "UNNEST", "LATERAL"):
                    continue
                err(f, f"FROM/JOIN の '{nm}' が、このファイルで CREATE TABLE されていません")
        # D. Avro シンク / ソース ⇔ スキーマ
        for name, cols, opts in kafka_avro:
            real = {c for c, is_meta in cols if not is_meta}
            best, best_score = None, -1
            for k, fields in avro_fields.items():
                score = len(real & set(fields))
                if score > best_score:
                    best, best_score = k, score
            if name.split(".")[-1] in DERIVED_TABLES and (best is None or best_score < max(2, int(len(real) * 0.8))):
                continue
            if best is None or best_score < max(2, int(len(real) * 0.8)):
                warn(f, f"表 '{name}' (Avro) に対応する .avsc を、特定できません (スキーマの無い、派生のトピックなら、問題ありません)")
                continue
            fields = avro_fields[best]
            extra = sorted(real - set(fields))
            if extra:
                err(f, f"表 '{name}' に、スキーマ {best} に無い列があります (綴りの誤りか): {', '.join(extra)}")
            if name.split(".")[-1] in inserted:  # 書き込む側 (シンク) だけ、必須の項目の欠けを検査する
                missing = sorted(k for k, req in fields.items() if req and k not in real)
                if missing:
                    err(f, f"シンク '{name}' に、スキーマ {best} の必須の項目が足りません: {', '.join(missing)}")

    # E. Trino のビュー ⇔ Iceberg の DDL
    for f, stmts in trino.items():
        for s in stmts:
            if not re.match(r"\s*CREATE\s+(OR\s+REPLACE\s+)?VIEW", s, re.I):
                continue
            src = re.findall(r"\b(?:FROM|JOIN)\s+iceberg\.dataproducts\.(\w+)", s, re.I)
            for tname in src:
                if tname not in ice_tables:
                    err(f, f"ビューが読む表 iceberg.dataproducts.{tname} が、Iceberg の DDL にありません")
            sel = re.match(r"[\s\S]*?\bSELECT\b([\s\S]*?)\bFROM\b", s, re.I)
            if sel and len(src) == 1 and src[0] in ice_tables:
                for item in split_top(sel.group(1)):
                    m = re.fullmatch(r"(?:\w+\.)?(\w+)(?:\s+(?:AS\s+)?\w+)?", item.strip(), re.I)
                    if m and m.group(1) not in ice_tables[src[0]][0]:
                        err(f, f"ビューの列 '{m.group(1)}' が、表 {src[0]} ({ice_tables[src[0]][1]}) にありません")

    # 結果
    n = (len(avros), sum(map(len, flink.values())), sum(map(len, iceberg.values())), sum(map(len, trino.values())))
    print(f"検査した数: Avro {n[0]} / Flink の文 {n[1]} (ファイル {len(flink)}) / "
          f"Iceberg の文 {n[2]} (ファイル {len(iceberg)}) / Trino の文 {n[3]} (ファイル {len(trino)})")
    for w in warnings:
        print(f"WARN  {w}")
    for e in errors:
        print(f"ERROR {e}")
    bad = len(errors) + (len(warnings) if a.strict else 0)
    print(f"結果: エラー {len(errors)} 件 / 警告 {len(warnings)} 件 -> {'NG' if bad else 'OK'}")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
