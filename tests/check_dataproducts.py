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
  G. スキーマの複製のずれ: datamesh-console / アプリ (quarkusdroneshop-*) にある .avsc の複製が、元と一致する
  H. 型の一致: Avro ⇔ Flink の Kafka 表 (名前だけでなく、型・DECIMAL の桁・ROW の中身)
  I. Flink の INSERT: 列数が、書き込み先と同じ / SELECT の列が、読み込み元にある / 型が、書き込み先に合う
  J. トピックのつながり: 読むトピックを書くものがある / 同じトピックの Avro subject が一致する
  K. スキーマ進化: git の前のバージョン (--base) と比べて、Avro の後方互換を壊していない

使い方:  python3 tests/check_dataproducts.py [--root <dir>] [--repo-root <dir>] [--base <git ref>] [--strict]
                                          [--html <出力先>] [--self-test-log <file>]   (HTML のレポートを書く)
  終了コード: 0 = 問題なし / 1 = エラーあり (--strict では、警告も、エラー扱い)
"""
import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import dp_types as T  # noqa: E402

# SQL の中で使ってよい ${変数}。投入時に envsubst で埋める (ocpdeploy.sh)。増やすときは、ここに足す
KNOWN_VARS = {
    "KAFKA_BOOTSTRAP_URLS", "APICURIO_REGISTRY_URL", "ICEBERG_REST_CATALOG_URL",
    "ORDERS_IN_TOPIC", "ORDERS_UP_TOPIC", "EIGHTY_SIX_TOPIC",
    "ORDER_EVENTS_TOPIC", "ORDER_EVENTS_REGISTRY_URL",
    "INVENTORY_EVENTS_TOPIC", "INVENTORY_EVENTS_REGISTRY_URL",
    "PSEUDONYM_SECRET",     # お客様名の仮名化 (Secret dataproducts-pseudonym)
}
# 対応する .avsc を持たない、派生のトピックの表 (Flink が作り、Apicurio に subject だけを登録する)。--strict で警告にしない
DERIVED_TABLES = {"component_stock_current"}
# トピックのつながり (J)。Flink の外 (アプリ・Debezium) が書く / 読むトピック。アプリの application.properties から調べた。
# アプリのトピックを足したり、変えたりしたら、ここも直す (サイトごとの接頭辞 shop-asite. などは、取り除いて比べる)
VAR_TOPICS = {"${ORDER_EVENTS_TOPIC}": "dataproduct-order-events", "${INVENTORY_EVENTS_TOPIC}": "dataproduct-inventory-events"}
APP_TOPICS_PRODUCED = {"${ORDERS_IN_TOPIC}", "${ORDERS_UP_TOPIC}", "${EIGHTY_SIX_TOPIC}",
                       "inventory-out", "dataproduct-component-stock-decrement",
                       "dataproduct-production-result", "dataproduct-process-progress"}
APP_TOPICS_CONSUMED = {"dataproduct-sales-trends-5m", "dataproduct-sales-trends-daily",
                       "dataproduct-assembly-lead-time-qdca10", "dataproduct-assembly-lead-time-qdca10pro",
                       "inventory_turnover", "dataproduct-stockout-risk", "dataproduct-customer-360",
                       "dataproduct-component-stock-quantity", "dataproduct-assembly-dispatch",
                       "dataproduct-assembly-order-work"}
SKIP_DIRS = {"node_modules", "target", ".git", "tests", "build", "dist", "coverage", "__pycache__"}
SQL_START = {"CREATE", "INSERT", "SET", "USE", "DROP", "ALTER", "BEGIN", "END", "EXECUTE", "WITH", "SELECT", "RESET", "ADD"}
AVRO_PRIMITIVES = {"null", "boolean", "int", "long", "float", "double", "bytes", "string"}

errors, warnings = [], []
CHECKED = {}          # 検査の種類ごとの、検査した数
EVOLUTION_AS_NOTE = [False]   # True のとき、K (後方互換の違反) を、エラーにせず、注記にする (リリース可否の判定が、人の判断に回す)
MODEL = {}            # 検査で読み取った内容 (リリース可否の判定 dp_gate.py が、使う)
COPIES = {}           # 元の .avsc → 複製の場所 (G が、見つけたもの)
records = []          # (重大度, 検査の種類, 場所, 内容) レポート用
_cur = ["A"]          # いま行っている検査の種類。err / warn が、既定で使う

CATEGORIES = {
    "A": "Avro スキーマの正しさ", "B": "SQL の構文 (かっこ・引用符・変数)", "C": "Flink の表の定義",
    "D": "Avro の表 ⇔ スキーマの列", "E": "Trino のビュー ⇔ Iceberg の DDL", "F": "Iceberg の INSERT 先",
    "G": "スキーマの複製のずれ", "H": "Avro ⇔ Flink の型", "I": "Flink の INSERT (列数・列・型)",
    "J": "トピックのつながり", "K": "スキーマ進化 (後方互換)", "L": "Flink ジョブの名前 (pipeline.name)",
}


def err(where, msg, cat=None):
    errors.append(f"{where}: {msg}")
    records.append(("error", cat or _cur[0], where, msg))


def warn(where, msg, cat=None):
    warnings.append(f"{where}: {msg}")
    records.append(("warn", cat or _cur[0], where, msg))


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


# ───────────────────────── 型つきの列 / INSERT の解析 ─────────────────────────
def typed_cols(stmt, dialect):
    """CREATE TABLE → (表名, [(列名, 型の木 or None, 計算列/メタデータか)])。CREATE TABLE でなければ None"""
    m = re.match(r"\s*CREATE\s+(?:TEMPORARY\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([\w.`]+)\s*\(", stmt, re.I)
    if not m:
        return None
    i, depth = m.end(), 1
    while i < len(stmt) and depth:
        depth += {"(": 1, ")": -1}.get(stmt[i], 0)
        i += 1
    cols = []
    for item in split_top(stmt[m.end():i - 1]):
        first = re.match(r"`?([A-Za-z_]\w*)`?\s*(.*)", item, re.S)
        if not first or first.group(1).upper() in ("WATERMARK", "PRIMARY", "CONSTRAINT", "UNIQUE"):
            continue
        rest = first.group(2).strip()
        computed = rest.upper().startswith("AS ") or bool(re.search(r"\bMETADATA\b", rest, re.I))
        text = re.split(r"\s+(?:NOT\s+NULL|NULL|METADATA|COMMENT|PRIMARY|AS)\b", rest, maxsplit=1, flags=re.I)[0]
        cols.append((first.group(1), None if computed else T.parse_type(text, dialect), computed))
    return m.group(1).replace("`", "").split(".")[-1], cols


def split_paren(s):
    """かっこの外の , で分ける (SELECT の列用。< > は、比較演算子なので、数えない)"""
    out, depth, cur, q = [], 0, [], None
    for c in s:
        if q:
            cur.append(c)
            q = None if c == q else q
            continue
        if c in ("'", '"', "`"):
            q = c; cur.append(c); continue
        depth += {"(": 1, ")": -1}.get(c, 0)
        if c == "," and depth == 0:
            out.append("".join(cur).strip()); cur = []
        else:
            cur.append(c)
    if "".join(cur).strip():
        out.append("".join(cur).strip())
    return out


def parse_insert(stmt):
    """INSERT INTO t SELECT ... FROM ... → {target, items, from} (SELECT * / DISTINCT は None)"""
    m = re.match(r"\s*INSERT\s+(?:INTO|OVERWRITE)\s+([\w.`]+)\s+SELECT\b", stmt, re.I)
    if not m:
        return None
    rest = stmt[m.end():]
    depth, q, at = 0, None, None
    for i, c in enumerate(rest):
        if q:
            q = None if c == q else q
        elif c in ("'", '"', "`"):
            q = c
        elif c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
        elif depth == 0 and rest[i:i + 4].upper() == "FROM" and (i == 0 or not (rest[i - 1].isalnum() or rest[i - 1] == "_")) \
                and (i + 4 >= len(rest) or not (rest[i + 4].isalnum() or rest[i + 4] == "_")):
            at = i
            break
    sel, frm = (rest[:at], rest[at + 4:]) if at is not None else (rest, "")
    if sel.strip().startswith("*") or re.match(r"\s*DISTINCT\b", sel, re.I):
        return None
    return {"target": m.group(1).replace("`", ""), "items": split_paren(sel), "from": frm}


_AFTER_TABLE = {"WHERE", "GROUP", "JOIN", "LEFT", "RIGHT", "INNER", "FULL", "CROSS", "ORDER", "LIMIT", "HAVING", "ON", "UNION"}


def source_of(frm):
    """FROM の先 → (表名, 別名, ウィンドウか)。1 つの表を読むときだけ。JOIN・サブクエリは None"""
    ft = frm.strip()
    if re.search(r"\bJOIN\b", ft, re.I):
        return None
    m = re.match(r"TABLE\s*\(\s*TUMBLE\s*\(\s*TABLE\s+([A-Za-z_]\w*)", ft, re.I)
    if m:
        return m.group(1), None, True
    if ft.startswith("(") or not ft:
        return None
    m = re.match(r"([A-Za-z_][\w.`]*)(?:\s+(?:AS\s+)?([A-Za-z_]\w*))?", ft, re.I)
    if not m:
        return None
    alias = m.group(2)
    if alias and alias.upper() in _AFTER_TABLE:
        alias = None
    return m.group(1).replace("`", ""), alias, False


def _balanced(s):
    d = 0
    for c in s:
        d += {"(": 1, ")": -1}.get(c, 0)
        if d < 0:
            return False
    return d == 0


def split_alias(item):
    """'expr AS alias' → (expr, alias or None)"""
    m = re.match(r"(.*\S)\s+AS\s+([A-Za-z_]\w*)\s*$", item, re.I | re.S)
    if m and _balanced(m.group(1)):
        return m.group(1), m.group(2)
    return item, None


_PATH = re.compile(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*$")


def resolve_expr(e, cols, quals, windowed):
    """SELECT の式の型。分からないときは None"""
    e = e.strip()
    m = re.match(r"CAST\s*\((.*)\bAS\s+([A-Za-z_]+(?:\s*\(\s*\d+\s*(?:,\s*\d+\s*)?\))?(?:\s+WITH\s+LOCAL\s+TIME\s+ZONE)?)\s*\)$", e, re.I | re.S)
    if m and _balanced(m.group(1)):
        return T.parse_type(m.group(2), "flink")
    if re.fullmatch(r"'(?:[^']|'')*'", e):
        return ("STRING",)
    if e.upper() in ("TRUE", "FALSE"):
        return ("BOOLEAN",)
    if re.fullmatch(r"COUNT\s*\(.*\)", e, re.I | re.S) and _balanced(e[e.index("(") + 1:-1]):
        return ("BIGINT",)
    if re.fullmatch(r"(?:MD5|UUID)\s*\(.*\)", e, re.I | re.S) and _balanced(e[e.index("(") + 1:-1]):
        return ("STRING",)
    m = re.fullmatch(r"(?:MAX|MIN|LAST_VALUE|FIRST_VALUE)\s*\((.*)\)", e, re.I | re.S)
    if m and _balanced(m.group(1)):
        return resolve_expr(m.group(1), cols, quals, windowed)
    if _PATH.match(e):
        parts = e.split(".")
        if len(parts) > 1 and parts[0] in quals:
            parts = parts[1:]
        if windowed and len(parts) == 1 and parts[0] in ("window_start", "window_end", "window_time"):
            return ("TIMESTAMP", 3)
        t = cols.get(parts[0])
        for p in parts[1:]:
            if not t or t[0] != "ROW":
                return None
            t = dict(t[1]).get(p)
        return t
    return None


_SQL_WORDS = {"TRUE", "FALSE", "NULL", "CURRENT_TIMESTAMP", "CURRENT_DATE", "CURRENT_TIME", "LOCALTIMESTAMP", "LOCALTIME", "UNKNOWN"}


def _canon(n):
    """camelCase と snake_case の違いを、無視する (itemId と item_id は、同じ列と見なす)"""
    return n.replace("_", "").lower()


_NUM_RANK = {"TINYINT": 1, "SMALLINT": 2, "INT": 3, "BIGINT": 4, "FLOAT": 5, "DOUBLE": 6}


def insert_diff(src, dst, path):
    """INSERT の型の食い違い。数値の拡大 (INT → BIGINT など) と、時刻の精度の違いは、許す (警告)"""
    if src[0] in _NUM_RANK and dst[0] in _NUM_RANK and _NUM_RANK[src[0]] <= _NUM_RANK[dst[0]]:
        return []
    if src[0] == "DECIMAL" and dst[0] == "DECIMAL":
        return [("warn", f"{path}: DECIMAL の桁が違います ({T.show(src)} → {T.show(dst)})")] if src != dst else []
    return T.type_diff(src, dst, path, ts_precision_is_error=False)


def check_inserts(flink, file_tables, ice_tables):
    n = 0
    for f, stmts in flink.items():
        tabs = file_tables[f]
        for s in stmts:
            ins = parse_insert(s)
            if not ins:
                continue
            tgt_full = ins["target"]
            short = tgt_full.split(".")[-1]
            if "." in tgt_full:
                tcols = ice_tables.get(short, (None, None, None))[2]
            else:
                tcols = tabs.get(short)
            if tcols is None:
                continue  # 書き込み先が見つからない (C/F で、別に報告する)
            n += 1
            if any(c for _, _, c in tcols):
                targets = None  # メタデータ列があるときは、列数を比べない
            else:
                targets = tcols
            items = ins["items"]
            if targets is not None and len(items) != len(targets):
                err(f, f"INSERT INTO {tgt_full}: SELECT の列が {len(items)} 個、書き込み先の列が {len(targets)} 個です (位置で対応づくので、ずれます)")
                continue
            src = source_of(ins["from"])
            scols, snames, quals, windowed = None, set(), set(), False
            if src and "." not in src[0] and tabs.get(src[0]) is not None:
                scols = {n: t for n, t, comp in tabs[src[0]] if t is not None}
                snames = {n for n, _, _ in tabs[src[0]]}
                quals = {src[0]} | ({src[1]} if src[1] else set())
                windowed = src[2]
            for k, item in enumerate(items):
                expr, alias = split_alias(item)
                if scols is not None and _PATH.match(expr.strip()) and expr.strip().upper() not in _SQL_WORDS:
                    parts = expr.strip().split(".")
                    if len(parts) > 1 and parts[0] in quals:
                        parts = parts[1:]
                    if parts[0] not in snames and not (windowed and parts[0] in ("window_start", "window_end", "window_time")):
                        err(f, f"INSERT INTO {tgt_full}: 列 '{expr.strip()}' が、読み込み元の表 '{src[0]}' にありません")
                        continue
                if targets is None:
                    continue
                tname, ttype, _ = targets[k]
                nm = alias or (expr.strip().split(".")[-1] if _PATH.match(expr.strip()) else None)
                if nm and _canon(nm) != _canon(tname):
                    others = [j for j, (tn, _, _) in enumerate(targets) if j != k and _canon(tn) == _canon(nm)]
                    if others:  # 名前が、別の位置の列と一致する = 並べ順の誤り (単なる名前の違いは、よくあるので、警告しない)
                        warn(f, f"INSERT INTO {tgt_full}: {k + 1} 番目の列 '{nm}' は、書き込み先の {others[0] + 1} 番目の列 '{targets[others[0]][0]}' の名前です (位置で対応づくので、並べ順の誤りかもしれません)")
                if scols is not None and ttype is not None:
                    st = resolve_expr(expr, scols, quals, windowed)
                    if st is not None:
                        for sev, msg in insert_diff(st, ttype, f"INSERT INTO {tgt_full}: {k + 1} 番目の列 '{tname}'"):
                            (err if sev == "error" else warn)(f, msg)
    return n


# ───────────────────────── L. Flink ジョブの名前
_JOB_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9._/-]*$")
_SET_NAME_RE = re.compile(r"""^\s*SET\s+'pipeline\.name'\s*=\s*'([^']*)'\s*;""", re.I)
_SET_START_RE = re.compile(r"^\s*(?:BEGIN\s+STATEMENT\s+SET|EXECUTE\s+STATEMENT\s+SET)\b", re.I)
_INSERT_RE = re.compile(r"^\s*INSERT\s+(?:INTO|OVERWRITE)\b", re.I)
_END_RE = re.compile(r"^\s*END\s*;", re.I)


def job_units(text):
    """SQL から、ジョブの単位 (STATEMENT SET 1 つ、または、その外の INSERT 1 つ) を取り出す。
    → [(行番号, 直前の pipeline.name または None)]。ArgoCD の入れ替えは、この名前で、古いジョブを探して止める"""
    units, pending, in_set = [], None, False
    for i, line in enumerate(text.splitlines(), 1):
        if line.lstrip().startswith("--"):
            continue
        m = _SET_NAME_RE.match(line)
        if m:
            pending = m.group(1)
            continue
        if in_set:
            if _END_RE.match(line):
                in_set = False
            continue
        if _SET_START_RE.match(line):
            units.append((i, pending))
            pending, in_set = None, True
        elif _INSERT_RE.match(line):
            units.append((i, pending))
            pending = None
    return units


def check_job_names(root, flink):
    """L. すべてのジョブに、一意の pipeline.name があること。
    名前が無いと、実行中のジョブを、名前で特定できない (自動の名前は、同じ表への INSERT で重複する)。"""
    seen = {}
    n = 0
    for f in sorted(flink):
        text = (Path(root) / f).read_text(encoding="utf-8")
        for line_no, name in job_units(text):
            n += 1
            where = f"{f}:{line_no}"
            if not name:
                err(where, "ジョブに SET 'pipeline.name' = '<プロダクト>/<ジョブ名>'; が、ありません (直前の行に書く)", "L")
                continue
            if not _JOB_NAME_RE.match(name):
                err(where, f"pipeline.name '{name}' は、小文字・数字・ . _ / - だけにしてください", "L")
            if name.startswith("insert-into"):
                err(where, f"pipeline.name '{name}' は、Flink の自動の名前です。意味のある名前にしてください", "L")
            if name in seen:
                err(where, f"pipeline.name '{name}' が、{seen[name]} と重複しています (入れ替えで、別のジョブを止めてしまう)", "L")
            else:
                seen[name] = where
    return n


# ───────────────────────── 複製 / 進化 / トピック ─────────────────────────
def _norm_json(t, drop_top=False):
    def go(x, top=False):
        if isinstance(x, dict):
            return {k: go(v) for k, v in x.items() if k not in ("doc", "aliases") and not (top and drop_top and k in ("name", "namespace"))}
        if isinstance(x, list):
            return [go(v) for v in x]
        return x
    return go(t, True)


def _full_name(s):
    if not isinstance(s, dict) or not s.get("name"):
        return None
    nm = s["name"]
    if "." in nm:
        return nm
    return f"{s['namespace']}.{nm}" if s.get("namespace") else None


def _field_names(schema):
    """record の項目名を、入れ子も含めて、'a.b' の形で集める"""
    out = []

    def go(t, prefix, seen=()):
        if isinstance(t, list):
            for x in t:
                go(x, prefix, seen)
        elif isinstance(t, dict):
            if t.get("type") in ("record", "error"):
                for f in t.get("fields", []):
                    nm = f"{prefix}.{f['name']}" if prefix else f["name"]
                    out.append(nm)
                    go(f.get("type"), nm, seen)
            elif t.get("type") == "array":
                go(t.get("items"), prefix, seen)
            elif t.get("type") == "map":
                go(t.get("values"), prefix, seen)
            elif isinstance(t.get("type"), (dict, list)):
                go(t["type"], prefix, seen)
    go(schema, "")
    return sorted(out)


def check_copies(root, repo_root, avros):
    """G. datamesh-console / アプリにある .avsc の複製が、元と一致するか"""
    by_full, by_base = {}, {}
    for rel_, sc in avros.items():
        fn = _full_name(sc)
        if fn:
            by_full[fn] = (rel_, sc)
        by_base[Path(rel_).name] = (rel_, sc)
    root_res = root.resolve()
    n = 0
    for d, dirs, fs in os.walk(repo_root):
        dirs[:] = [x for x in dirs if x not in SKIP_DIRS]
        if Path(d).resolve() == root_res or root_res in Path(d).resolve().parents:
            dirs[:] = []
            continue
        for fn in fs:
            if not fn.endswith(".avsc"):
                continue
            p = Path(d) / fn
            where = str(p.relative_to(repo_root))
            try:
                sc = json.loads(p.read_text(encoding="utf-8"))
            except Exception:  # noqa: BLE001
                continue
            full = _full_name(sc)
            hit = by_full.get(full) if full else None
            by_name_only = False
            if not hit and fn in by_base:
                hit, by_name_only = by_base[fn], True
            if not hit:
                continue
            n += 1
            orig_rel, orig = hit
            COPIES.setdefault(orig_rel, []).append(where)
            if _norm_json(sc, by_name_only) == _norm_json(orig, by_name_only):
                continue
            if isinstance(sc, dict) and str(sc.get("namespace", "")).startswith("org.apache.flink.avro.generated"):
                # Flink が、表の定義から自動生成したスキーマ (すべて nullable、enum は string)。項目名の構造だけを比べる
                da = _field_names(sc)
                db = _field_names(orig)
                if da != db:
                    only = sorted(set(da) ^ set(db))
                    (warn if "eval" in p.parts else err)(where, f"元 ({orig_rel}) と、項目の構成が違います: {', '.join(only[:6])}")
                continue
            ta = T.avro_tree(sc, T.collect_named(sc))
            tb = T.avro_tree(orig, T.collect_named(orig))
            diffs = [m for sv, m in T.type_diff(ta, tb) if sv == "error"] or ["型は同じです。default・logicalType などの JSON が違います"]
            report = warn if ("eval" in p.parts) else err
            report(where, f"元 ({orig_rel}) と、内容が違います: {'; '.join(diffs[:3])}")
    return n


def git_env():
    """git を実行する環境。Pipeline では、clone した Task と、検査の Task で、ユーザーが違い、
    git が "dubious ownership" で拒否する。読み取りだけなので、このディレクトリを信頼する (設定ファイルは、書かない)"""
    env = dict(os.environ)
    n = int(env.get("GIT_CONFIG_COUNT", "0") or 0)
    env["GIT_CONFIG_COUNT"] = str(n + 1)
    env[f"GIT_CONFIG_KEY_{n}"] = "safe.directory"
    env[f"GIT_CONFIG_VALUE_{n}"] = "*"
    return env


def check_evolution(root, avros, base):
    """K. git の base と比べた、Avro の後方互換。base が None のときは、何もしない"""
    if not base:
        return 0
    try:
        ok = subprocess.run(["git", "-C", str(root), "rev-parse", "--verify", "--quiet", f"{base}^{{commit}}"],
                            capture_output=True, text=True, timeout=30, env=git_env())
    except Exception:  # noqa: BLE001
        warn("git", "git を実行できないため、スキーマ進化の検査を省略しました")
        return 0
    if ok.returncode != 0:
        # 比べる版が無いのに、黙って「変更なし」にしない (浅い clone で、よく起きる)
        warn("git", f"比較元の版 '{base}' が、見つかりません。スキーマ進化の検査を省略しました (浅い clone なら、GIT_DEPTH を増やす): {ok.stderr.strip()[:120]}")
        return 0
    n = 0
    for rel_, new in avros.items():
        try:
            old_text = subprocess.run(["git", "-C", str(root), "show", f"{base}:./{rel_}"], capture_output=True, text=True, timeout=30, env=git_env())
        except Exception:  # noqa: BLE001
            warn("git", "git を実行できないため、スキーマ進化の検査を省略しました")
            return n
        if old_text.returncode != 0:
            continue  # 新しいファイル (比べる相手がない)
        try:
            old = json.loads(old_text.stdout)
        except Exception:  # noqa: BLE001
            continue
        if _norm_json(old) == _norm_json(new):
            continue
        n += 1
        for p in T.avro_compat(new, old):
            if EVOLUTION_AS_NOTE[0]:
                records.append(("note", "K", rel_, f"{base} の版と、後方互換ではありません: {p}"))
            else:
                err(rel_, f"{base} の版と、後方互換ではありません: {p}")
    return n


def _strip_prefix(topic):
    return re.sub(r"^shop-[a-z0-9]+\.", "", topic)


def onboarding_topics(root):
    """Topic オンボーディングの依頼 (onboarding/<名前>/data-product.yaml) が宣言した、入力と出力の Topic。
    入力 = 既存の Topic (書き手は、このリポジトリの外のことがある)。出力 = 外部に公開する Topic (読み手は、このリポジトリの外)。
    → (入力の集合, 出力の集合)。読めない定義は、無視する (その検査は、check_onboarding.py がする)"""
    ins, outs = set(), set()
    try:
        import check_onboarding
        for f in sorted((Path(root) / "onboarding").glob("*/data-product.yaml")):
            try:
                sp = check_onboarding.parse_yaml(f.read_text(encoding="utf-8")).get("spec") or {}
            except Exception:
                continue
            ins |= {x.get("topic") for x in sp.get("inputs") or [] if isinstance(x, dict) and x.get("topic")}
            outs |= {x.get("topic") for x in sp.get("outputs") or [] if isinstance(x, dict) and x.get("topic")}
    except ImportError:
        pass
    return ins, outs


def check_topics(kafka_tables, onboarding=(frozenset(), frozenset())):
    """J. kafka_tables: [(file, 表名, topic, subject, 書き込む側か, 派生か)]"""
    produced = {VAR_TOPICS.get(t, t) for _, _, t, _, sink, _ in kafka_tables if sink}
    produced |= {VAR_TOPICS.get(t, t) for t in APP_TOPICS_PRODUCED} | set(onboarding[0])
    consumed = {VAR_TOPICS.get(t, t) for _, _, t, _, sink, _ in kafka_tables if not sink} | APP_TOPICS_CONSUMED | set(onboarding[1])
    subjects, writers = {}, {}
    for f, name, topic, subject, sink, derived in kafka_tables:
        key = VAR_TOPICS.get(topic, topic)
        if not sink and key not in produced:
            err(f, f"表 '{name}' が読むトピック '{topic}' を、書くものがありません (Flink のシンクにも、アプリの一覧 APP_TOPICS_PRODUCED にもない。typo か、一覧の更新漏れ)")
        if sink and key not in consumed and not derived:
            warn(f, f"表 '{name}' が書くトピック '{topic}' を、読むものがありません (Flink にも、アプリの一覧 APP_TOPICS_CONSUMED にもない)")
        if subject:
            subjects.setdefault(key, {}).setdefault(subject, []).append(f"{f}:{name}")
        if sink:
            writers.setdefault(key, set()).add(f.split("/")[0])
    for key, subs in subjects.items():
        if len(subs) > 1:
            desc = " / ".join(f"{s} ({', '.join(v[:2])})" for s, v in subs.items())
            err("topics", f"トピック '{key}' の Avro subject が、表によって違います: {desc} (書き手と読み手で、スキーマが引けなくなる)")
    for key, prods in writers.items():
        if len(prods) > 1:
            warn("topics", f"トピック '{key}' を、複数のプロダクトが書いています: {', '.join(sorted(prods))}")


# ───────────────────────── 本体 ─────────────────────────
def run(root, repo_root=None, base=None, strict=False, out=print, html_dir=None, self_test_log=None, site=None, gate=None, evolution_as_note=False):
    """検査を行う → (エラーの数, 警告の数)。html_dir を渡すと、HTML のレポート (index.html) も書く"""
    errors.clear()
    warnings.clear()
    records.clear()
    EVOLUTION_AS_NOTE[0] = evolution_as_note
    MODEL.clear()
    COPIES.clear()
    root = Path(root)
    repo_root = Path(repo_root) if repo_root else root.parent
    files = lambda pat: sorted(p for p in root.rglob(pat) if ".git" not in p.relative_to(root).parts and "tests" not in p.relative_to(root).parts)  # noqa: E731
    rel = lambda p: str(p.relative_to(root))  # noqa: E731

    # A. Avro
    _cur[0] = "A"
    avros = {}
    for p in files("*.avsc"):
        s = check_avro(p, rel(p))
        if s is not None:
            avros[rel(p)] = s

    # B. SQL (全部) と、種類ごとの整理
    _cur[0] = "B"
    flink, iceberg, trino = {}, {}, {}
    for p in files("*.sql"):
        stmts = check_sql(p, rel(p))
        kind = p.parent.name
        {"flink": flink, "iceberg": iceberg, "trino": trino}.get(kind, {}).__setitem__(rel(p), stmts)
        # maintenance/ は、一度きりの作業の SQL (ArgoCD の対象外)。構文は、上で検査する。
        if kind not in ("flink", "iceberg", "trino", "maintenance"):
            warn(rel(p), f"想定外の置き場所です ({kind}/)。flink/ iceberg/ trino/ のどれかに置く")

    # Iceberg の表 (全プロダクト共通。Trino のビューが、他のプロダクトの表を読むため)
    ice_tables = {}
    for f, stmts in iceberg.items():
        for s in stmts:
            t = parse_create_table(s)
            if t:
                tc = typed_cols(s, "trino")
                ice_tables[t[0].split(".")[-1]] = ([c for c, _ in t[1]], f, tc[1] if tc else None)
    if not ice_tables:
        err("iceberg/", "Iceberg の表が、1 つも見つかりません")

    # C/D/F/H. Flink
    _cur[0] = "C"
    avro_fields = {k: avro_top_fields(v) for k, v in avros.items()}
    file_tables, kafka_tables, n_types = {}, [], 0
    for f, stmts in flink.items():
        tables, cols_of, kafka_avro = set(), {}, []
        typed = {}
        for s in stmts:
            t = parse_create_table(s)
            if t:
                tables.add(t[0].split(".")[-1]); cols_of[t[0].split(".")[-1]] = t
                tc = typed_cols(s, "flink")
                if tc:
                    typed[tc[0]] = tc[1]
                if "avro" in t[2].get("value.format", "") or "avro" in t[2].get("format", ""):
                    kafka_avro.append(t)
        file_tables[f] = typed
        for s in stmts:
            vm = re.match(r"\s*CREATE\s+(?:TEMPORARY\s+)?VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?([\w`]+)", s, re.I)
            if vm:
                tables.add(vm.group(1).replace("`", ""))
        inserted = set()
        for s in stmts:
            for tgt in re.findall(r"\bINSERT\s+(?:INTO|OVERWRITE)\s+([\w.`]+)", s, re.I):
                inserted.add(tgt.replace("`", "").split(".")[-1])
        for nm, (name_, cols_, opts_) in cols_of.items():
            if opts_.get("connector", "") in ("kafka", "upsert-kafka") and opts_.get("topic"):
                kafka_tables.append((f, nm, opts_["topic"], opts_.get("value.avro-confluent.subject"), nm in inserted, nm in DERIVED_TABLES))
        for s in stmts:
            cte = set(re.findall(r"\bWITH\s+(\w+)\s+AS\b|,\s*(\w+)\s+AS\s*\(", s, re.I))
            cte = {x for pair in cte for x in pair if x}
            for tgt in re.findall(r"\bINSERT\s+(?:INTO|OVERWRITE)\s+([\w.`]+)", s, re.I):
                short = tgt.replace("`", "").split(".")[-1]
                if "." in tgt and short in ice_tables:
                    pass
                elif short not in tables:
                    if "." in tgt:
                        err(f, f"INSERT 先 '{tgt}' が、Iceberg の DDL (iceberg/*.sql) にありません", "F")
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
        # D/H. Avro シンク / ソース ⇔ スキーマ (名前と、型)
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
                warn(f, f"表 '{name}' (Avro) に対応する .avsc を、特定できません (スキーマの無い、派生のトピックなら、問題ありません)", "D")
                continue
            fields = avro_fields[best]
            MODEL.setdefault("table_schema", {})[(f, name.split(".")[-1])] = best
            extra = sorted(real - set(fields))
            if extra:
                err(f, f"表 '{name}' に、スキーマ {best} に無い列があります (綴りの誤りか): {', '.join(extra)}", "D")
            if name.split(".")[-1] in inserted:  # 書き込む側 (シンク) だけ、必須の項目の欠けを検査する
                missing = sorted(k for k, req in fields.items() if req and k not in real)
                if missing:
                    err(f, f"シンク '{name}' に、スキーマ {best} の必須の項目が足りません: {', '.join(missing)}", "D")
            # H. 型
            sc = avros[best]
            atree = T.avro_tree(sc, T.collect_named(sc))
            afields = dict(atree[1]) if atree[0] == "ROW" else {}
            for cname, ctype, comp in typed.get(name.split(".")[-1], []):
                if comp or ctype is None or cname not in afields:
                    continue
                n_types += 1
                is_sink = name.split(".")[-1] in inserted
                for sev, msg in T.type_diff(afields[cname], ctype, f"表 '{name}' の列 '{cname}' (スキーマ {best})", a_extra_ok=not is_sink):
                    (err if sev == "error" else warn)(f, msg, "H")

    # I. INSERT の列数・列・型
    _cur[0] = "I"
    n_ins = check_inserts(flink, file_tables, ice_tables)

    # L. Flink ジョブの名前
    _cur[0] = "L"
    n_jobs = check_job_names(root, flink)

    # E. Trino のビュー ⇔ Iceberg の DDL
    _cur[0] = "E"
    n_views = 0
    for f, stmts in trino.items():
        for s in stmts:
            if not re.match(r"\s*CREATE\s+(OR\s+REPLACE\s+)?VIEW", s, re.I):
                continue
            n_views += 1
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

    # J. トピックのつながり
    _cur[0] = "J"
    check_topics(kafka_tables, onboarding_topics(root))
    # G. スキーマの複製
    _cur[0] = "G"
    n_copies = check_copies(root, repo_root, avros) if repo_root.exists() else 0
    # K. スキーマ進化
    _cur[0] = "K"
    n_evo = check_evolution(root, avros, base)
    n_ice_ins = sum(1 for stmts in flink.values() for st in stmts
                    if re.match(r"\s*INSERT\s+(?:INTO|OVERWRITE)\s+[\w`]+\.", st, re.I))
    MODEL.update(kafka_tables=list(kafka_tables), avros=avros, flink=flink, iceberg=iceberg, trino=trino)
    CHECKED.clear()
    CHECKED.update({"A": len(avros), "B": sum(map(len, flink.values())) + sum(map(len, iceberg.values())) + sum(map(len, trino.values())),
                    "C": sum(map(len, flink.values())), "D": sum(1 for k in kafka_tables), "E": n_views, "F": n_ice_ins,
                    "G": n_copies, "H": n_types, "I": n_ins, "J": len(kafka_tables), "K": n_evo, "L": n_jobs})
    CHECKED["_base"] = base

    n = (len(avros), sum(map(len, flink.values())), sum(map(len, iceberg.values())), sum(map(len, trino.values())))
    out(f"検査した数: Avro {n[0]} / Flink の文 {n[1]} (ファイル {len(flink)}) / "
        f"Iceberg の文 {n[2]} (ファイル {len(iceberg)}) / Trino の文 {n[3]} (ファイル {len(trino)})")
    out(f"            列の型 {n_types} / Kafka の表 {len(kafka_tables)} / スキーマの複製 {n_copies} / 変更のあったスキーマ {n_evo}"
        + ("" if base else " (--base が無いので、進化の検査は省略)"))
    for w in warnings:
        out(f"WARN  {w}")
    for e in errors:
        out(f"ERROR {e}")
    bad = len(errors) + (len(warnings) if strict else 0)
    out(f"結果: エラー {len(errors)} 件 / 警告 {len(warnings)} 件 -> {'NG' if bad else 'OK'}")
    if html_dir:
        import dp_report
        rev = None
        try:
            rev = subprocess.run(["git", "-C", str(root), "rev-parse", "--short", "HEAD"], capture_output=True, text=True, timeout=10, env=git_env()).stdout.strip() or None
        except Exception:  # noqa: BLE001
            pass
        path = dp_report.write_html(html_dir, records=list(records), categories=CATEGORIES, checked=dict(CHECKED), root=root,
                                    strict=strict, self_test_log=self_test_log, git_rev=rev, site=site, gate=gate)
        out(f"レポート: {path}")
    return len(errors), len(warnings)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default=str(Path(__file__).resolve().parent.parent))
    ap.add_argument("--repo-root", default=None, help="複製 (datamesh-console・アプリ) を探す、上位のディレクトリ。省略時は、--root の 1 つ上")
    ap.add_argument("--base", default=None, help="スキーマ進化の比較元の git の版 (例: HEAD, origin/main)。省略すると、進化の検査はしない")
    ap.add_argument("--strict", action="store_true", help="警告も、エラーとして扱う")
    ap.add_argument("--html", default=None, help="HTML のレポート (index.html) を書く、出力先のディレクトリ")
    ap.add_argument("--self-test-log", default=None, help="検査自体のテストの出力 (レポートに載せる)")
    ap.add_argument("--release-gate", default=None, metavar="DIR",
                    help="リリース可否を判定して、DIR/release-gate.json (と、DIR/release-decision) に書く。--base が必要。"
                         "判定の結果 (blocked など) では、終了コードを変えない (検査のエラーだけが、失敗)")
    ap.add_argument("--contracts", action="store_true",
                    help="リリースの判定で、OpenMetadata の契約・所有者・品質条件も確かめる (G-01)。環境変数 OPENMETADATA_URL / OPENMETADATA_TOKEN を使う")
    ap.add_argument("--site", default=None, help="このサイトに配備するプロダクトだけを、リリースの判定と、Pipeline を止める条件の対象にする (例: asite)。"
                    "検査は、全プロダクトに行い、別のサイトのプロダクトのエラーは、止めずに、記録だけ残す。プロダクトに分けられないエラー (共通) は、止める")
    a = ap.parse_args()
    gate = None
    if a.release_gate:
        import dp_gate
        try:
            contracts = None
            if a.contracts:
                import dp_contract
                url = os.environ.get("OPENMETADATA_URL", "")
                if not url:
                    raise dp_gate.GateError("--contracts には、OPENMETADATA_URL が必要です")
                contracts = dp_contract.checker(a.root, url, os.environ.get("OPENMETADATA_TOKEN", ""))
            gate = dp_gate.evaluate(a.root, a.repo_root, a.base, a.strict, a.site, contracts)
        except dp_gate.GateError as e:
            # 比べられないときは、安全側 (blocked) にする。自動の Sync を、させない
            print(f"リリース可否: 判定できません ({e}) → blocked")
            gate = {"base": a.base, "decision": "blocked", "release_ok": False, "error": str(e), "products": {}, "auto_sync": [], "hold": [], "changed_files": 0, "checker": {}}
        dp_gate.write_json(Path(a.release_gate) / "release-gate.json", gate)
        (Path(a.release_gate) / "release-decision").write_text(gate["decision"], encoding="utf-8")
        dp_gate.write_text_outputs(a.release_gate, gate)
        print(f"リリース可否: {gate['decision']} (自動 Sync {len(gate['auto_sync'])} / 人が判断 {len(gate['hold'])})")
        for p, v in gate["products"].items():
            if v["level"] != "unchanged":
                print(f"  {v['level']:<8} {p}" + (f"  ← {v['reasons'][0][:100]}" if v["reasons"] else ""))
    e, w = run(a.root, a.repo_root, a.base, a.strict, html_dir=a.html, self_test_log=a.self_test_log, gate=gate,
               evolution_as_note=bool(a.release_gate))
    if a.site:
        import dp_gate
        keep = dp_gate.site_products(a.root, a.site)
        errs = [r for r in records if r[0] == "error" or (a.strict and r[0] == "warn")]
        blocking = [r for r in errs if dp_gate.blocks_site(r[2], keep)]
        print(f"サイト {a.site}: 止める条件のエラー {len(blocking)} 件 / 別のサイトのプロダクトのエラー (止めない) {len(errs) - len(blocking)} 件")
        for r in blocking[:10]:
            print(f"  [{r[1]}] {r[2]}: {r[3]}"[:200])
        return 1 if blocking else 0
    return 1 if (e + (w if a.strict else 0)) else 0


if __name__ == "__main__":
    sys.exit(main())
