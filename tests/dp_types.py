"""データプロダクトの検査で使う、型の解析と比較 (標準ライブラリだけ。副作用なし)。

  - SQL の型 (Flink / Trino) の文字列 → 型の木 (parse_type)
  - Avro のスキーマ → 同じ形の型の木 (avro_tree)
  - 2 つの型の木の比較 (type_diff)
  - Avro の後方互換 (reader が新しい、writer が古い) の検査 (avro_compat)

型の木は、タプルで表す:
  ("STRING",) ("INT",) ("BIGINT",) ("FLOAT",) ("DOUBLE",) ("BOOLEAN",) ("BYTES",) ("DATE",)
  ("DECIMAL", p, s) ("TIMESTAMP", p) ("TIMESTAMP_LTZ", p) ("TIMESTAMP_ANY", p)   # ANY は Avro の logicalType (どちらの時刻型にも対応)
  ("ROW", ((名前, 型), ...)) ("ARRAY", 型) ("MAP", キー, 値) ("ENUM", (記号, ...)) ("UNION", (型, ...))
"""
import json
import re

_WORD = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_SCALARS_STRING = {"STRING", "VARCHAR", "CHAR", "TEXT", "CHARACTER"}
_SCALARS_BYTES = {"BYTES", "VARBINARY", "BINARY", "BYTEA"}


def _ws(s, i):
    while i < len(s) and s[i].isspace():
        i += 1
    return i


def _norm_scalar(word, args, tz, dialect):
    if word in _SCALARS_STRING:
        return ("STRING",)
    if word in ("INT", "INTEGER"):
        return ("INT",)
    if word in ("BIGINT", "LONG"):
        return ("BIGINT",)
    if word in ("SMALLINT", "TINYINT", "DATE", "BOOLEAN", "DOUBLE"):
        return (word,)
    if word in ("FLOAT", "REAL"):
        return ("FLOAT",)
    if word in _SCALARS_BYTES:
        return ("BYTES",)
    if word in ("DECIMAL", "NUMERIC", "DEC"):
        p = args[0] if args else 10
        s = args[1] if len(args) > 1 else 0
        return ("DECIMAL", p, s)
    if word == "TIMESTAMP_LTZ":
        return ("TIMESTAMP_LTZ", args[0] if args else 6)
    if word == "TIMESTAMP":
        default = 6 if dialect == "flink" else 3  # 精度を省略したときの、既定値 (Flink は 6、Trino は 3)
        return ("TIMESTAMP_LTZ" if tz == "local" else "TIMESTAMP", args[0] if args else default)
    if word == "TIME":
        return ("TIME", args[0] if args else 0)
    return (word,)


def _parse(s, i, dialect):
    i = _ws(s, i)
    m = _WORD.match(s, i)
    if not m:
        raise ValueError(f"型を読めません: {s[i:i + 30]!r}")
    word = m.group(0).upper()
    i = m.end()
    j = _ws(s, i)
    if word in ("ROW", "STRUCT") and j < len(s) and s[j] in "<(":
        close = ">" if s[j] == "<" else ")"
        i = j + 1
        fields = []
        while True:
            i = _ws(s, i)
            if i >= len(s):
                raise ValueError("ROW が閉じていません")
            if s[i] == close:
                i += 1
                break
            m2 = re.match(r"`?([A-Za-z_]\w*)`?", s[i:])
            if not m2:
                raise ValueError(f"ROW の項目名を読めません: {s[i:i + 30]!r}")
            name = m2.group(1)
            i += m2.end()
            t, i = _parse(s, i, dialect)
            fields.append((name, t))
            i = _ws(s, i)
            if i < len(s) and s[i] == ",":
                i += 1
        return ("ROW", tuple(fields)), i
    if word == "ARRAY" and j < len(s) and s[j] == "(":     # Trino の書き方: ARRAY(VARCHAR)
        t, i = _parse(s, j + 1, dialect)
        while i < len(s) and s[i].isspace():
            i += 1
        if i >= len(s) or s[i] != ")":
            raise ValueError("ARRAY が閉じていません")
        return ("ARRAY", t), i + 1
    if word == "ARRAY" and j < len(s) and s[j] == "<":
        t, i = _parse(s, j + 1, dialect)
        i = _ws(s, i)
        if i >= len(s) or s[i] != ">":
            raise ValueError("ARRAY が閉じていません")
        return ("ARRAY", t), i + 1
    if word == "MAP" and j < len(s) and s[j] == "<":
        k, i = _parse(s, j + 1, dialect)
        i = _ws(s, i)
        if i >= len(s) or s[i] != ",":
            raise ValueError("MAP の , がありません")
        v, i = _parse(s, i + 1, dialect)
        i = _ws(s, i)
        if i >= len(s) or s[i] != ">":
            raise ValueError("MAP が閉じていません")
        return ("MAP", k, v), i + 1
    if word == "DOUBLE":
        m3 = re.match(r"\s+PRECISION\b", s[i:], re.I)
        if m3:
            i += m3.end()
    args = []
    if j < len(s) and s[j] == "(":
        k = s.index(")", j)
        args = [int(x) for x in s[j + 1:k].split(",") if x.strip().isdigit()]
        i = k + 1
    tz = None
    m4 = re.match(r"\s+WITH(OUT)?\s+(LOCAL\s+)?TIME\s+ZONE", s[i:], re.I)
    if m4:
        tz = "local" if m4.group(2) else ("none" if m4.group(1) else "with")
        i += m4.end()
    return _norm_scalar(word, args, tz, dialect), i


def parse_type(text, dialect="flink"):
    """SQL の型の文字列 → 型の木。読めないときは None。"""
    try:
        t, _ = _parse(text.strip(), 0, dialect)
        return t
    except (ValueError, IndexError):
        return None


# ───────────────────────── Avro → 型の木 ─────────────────────────
_AVRO_PRIM = {"string": ("STRING",), "int": ("INT",), "long": ("BIGINT",), "float": ("FLOAT",),
              "double": ("DOUBLE",), "boolean": ("BOOLEAN",), "bytes": ("BYTES",), "null": ("NULL",)}


def collect_named(schema, named=None, ns=""):
    """スキーマの中の、名前を持つ型 (record / enum / fixed) を集める"""
    named = {} if named is None else named
    if isinstance(schema, list):
        for x in schema:
            collect_named(x, named, ns)
    elif isinstance(schema, dict):
        kind = schema.get("type")
        if kind in ("record", "error", "enum", "fixed") and schema.get("name"):
            nm = schema["name"]
            nsx = schema.get("namespace", ns) if "." not in nm else nm.rsplit(".", 1)[0]
            short = nm.rsplit(".", 1)[-1]
            named[short] = schema
            named[f"{nsx}.{short}" if nsx else short] = schema
            if kind in ("record", "error"):
                for f in schema.get("fields", []):
                    collect_named(f.get("type"), named, nsx)
        elif kind == "array":
            collect_named(schema.get("items"), named, ns)
        elif kind == "map":
            collect_named(schema.get("values"), named, ns)
        elif isinstance(kind, (dict, list)):
            collect_named(kind, named, ns)
    return named


def avro_tree(t, named, _seen=()):
    if isinstance(t, str):
        if t in _AVRO_PRIM:
            return _AVRO_PRIM[t]
        if t in named and t not in _seen:
            return avro_tree(named[t], named, _seen + (t,))
        return ("UNKNOWN", t)
    if isinstance(t, list):
        non_null = [x for x in t if x != "null"]
        if not non_null:
            return ("NULL",)
        if len(non_null) == 1:
            return avro_tree(non_null[0], named, _seen)
        return ("UNION", tuple(avro_tree(x, named, _seen) for x in non_null))
    if not isinstance(t, dict):
        return ("UNKNOWN", repr(t))
    kind, logical = t.get("type"), t.get("logicalType")
    if kind in ("record", "error"):
        return ("ROW", tuple((f["name"], avro_tree(f.get("type"), named, _seen + (t.get("name", ""),)))
                             for f in t.get("fields", []) if "name" in f))
    if kind == "enum":
        return ("ENUM", tuple(t.get("symbols", [])))
    if kind == "array":
        return ("ARRAY", avro_tree(t.get("items"), named, _seen))
    if kind == "map":
        return ("MAP", ("STRING",), avro_tree(t.get("values"), named, _seen))
    if kind == "fixed":
        if logical == "decimal":
            return ("DECIMAL", t.get("precision", 10), t.get("scale", 0))
        return ("BYTES",)
    if logical == "decimal" and kind == "bytes":
        return ("DECIMAL", t.get("precision", 10), t.get("scale", 0))
    if kind == "long" and logical in ("timestamp-millis", "local-timestamp-millis"):
        return ("TIMESTAMP_ANY", 3)
    if kind == "long" and logical in ("timestamp-micros", "local-timestamp-micros"):
        return ("TIMESTAMP_ANY", 6)
    if kind == "int" and logical == "date":
        return ("DATE",)
    if isinstance(kind, (str, dict, list)):
        return avro_tree(kind, named, _seen)
    return ("UNKNOWN", repr(kind))


# ───────────────────────── 型の比較 ─────────────────────────
def type_diff(a, b, path="", ts_precision_is_error=True, a_extra_ok=False):
    """型の木 a と b の違い → [("error"|"warn", メッセージ)]。同じなら []。
    ts_precision_is_error=False のときは、時刻の精度の違い (TIMESTAMP(3) と (6) など) を、警告にする。
    a_extra_ok=True のときは、ROW で a にだけある項目を許す (a が Avro、b が、それを読む Flink の表のとき: 読む側は、項目が少なくてよい)。"""
    out = []
    ka, kb = a[0], b[0]
    where = f"{path}: " if path else ""
    ts = {"TIMESTAMP", "TIMESTAMP_LTZ", "TIMESTAMP_ANY"}
    if ka in ts and kb in ts:
        if a[1] != b[1]:
            out.append(("error" if ts_precision_is_error else "warn",
                        f"{where}時刻の精度が違います ({show(a)} と {show(b)})"))
        elif ka != kb and "TIMESTAMP_ANY" not in (ka, kb):
            out.append(("warn", f"{where}TIMESTAMP と TIMESTAMP_LTZ が、混ざっています ({show(a)} と {show(b)})"))
        return out
    if ka == "UNION" or kb == "UNION":
        out.append(("warn", f"{where}複数の型を取る union は、列の型と、対応づけられません ({show(a)} と {show(b)})"))
        return out
    if {ka, kb} == {"ENUM", "STRING"}:
        return out  # Flink は、Avro の enum を STRING として読み書きする (実際に稼働している)
    if ka != kb:
        out.append(("error", f"{where}型が違います ({show(a)} と {show(b)})"))
        return out
    if ka == "DECIMAL" and a[1:] != b[1:]:
        out.append(("error", f"{where}DECIMAL の桁が違います ({show(a)} と {show(b)})"))
    elif ka == "ROW":
        fa, fb = dict(a[1]), dict(b[1])
        for n in fa:
            if n not in fb and not a_extra_ok:
                out.append(("error", f"{where}項目 '{n}' が、片方にありません"))
        for n in fb:
            if n not in fa:
                out.append(("error", f"{where}項目 '{n}' が、片方にありません"))
        for n in fa:
            if n in fb:
                out += type_diff(fa[n], fb[n], f"{path}.{n}" if path else n, ts_precision_is_error, a_extra_ok)
        if not a_extra_ok and not [1 for s, _ in out if s == "error"] and [n for n, _ in a[1]] != [n for n, _ in b[1]]:
            out.append(("warn", f"{where}項目の順序が違います"))
    elif ka == "ARRAY":
        out += type_diff(a[1], b[1], f"{path}[]", ts_precision_is_error, a_extra_ok)
    elif ka == "MAP":
        out += type_diff(a[2], b[2], f"{path}{{}}", ts_precision_is_error, a_extra_ok)
    return out


def show(t):
    k = t[0]
    if k in ("TIMESTAMP", "TIMESTAMP_LTZ", "TIMESTAMP_ANY", "TIME"):
        return f"{k}({t[1]})"
    if k == "DECIMAL":
        return f"DECIMAL({t[1]},{t[2]})"
    if k == "ROW":
        return "ROW<" + ", ".join(f"{n} {show(x)}" for n, x in t[1]) + ">"
    if k == "ARRAY":
        return f"ARRAY<{show(t[1])}>"
    if k == "MAP":
        return f"MAP<{show(t[1])}, {show(t[2])}>"
    if k == "UNION":
        return "UNION<" + " | ".join(show(x) for x in t[1]) + ">"
    if k == "ENUM":
        return "ENUM"
    return k


# ───────────────────────── Avro の後方互換 ─────────────────────────
_PROMOTE = {("int", "long"), ("int", "float"), ("int", "double"), ("long", "float"), ("long", "double"),
            ("float", "double"), ("string", "bytes"), ("bytes", "string")}  # (writer, reader)


def _base(t):
    if isinstance(t, str):
        return t
    if isinstance(t, dict):
        k = t.get("type")
        return k if isinstance(k, str) else None
    return None


def _full(t, ns=""):
    nm = t.get("name", "")
    if "." in nm:
        return nm
    n = t.get("namespace", ns)
    return f"{n}.{nm}" if n else nm


def avro_compat(reader, writer):
    """reader (新しいスキーマ) が、writer (古いスキーマ) で書かれたデータを読めるか (BACKWARD)。
    → 問題の一覧 [str]。空なら、互換。"""
    rn, wn = collect_named(reader), collect_named(writer)
    problems = []

    def resolve(t, named):
        if isinstance(t, str) and t in named:
            return named[t]
        return t

    def can(r, w, path, depth=0):
        if depth > 40:
            return
        r, w = resolve(r, rn), resolve(w, wn)
        if isinstance(w, list):  # writer が union: すべての枝を、reader が読める必要がある
            for x in w:
                can(r, x, path, depth + 1)
            return
        if isinstance(r, list):  # reader が union: どれか 1 つの枝が、読めればよい
            for x in r:
                sub = []
                _try(x, w, path, sub, depth)
                if not sub:
                    return
            problems.append(f"{path}: reader の union に、writer の型 {_label(w)} を読める枝がありません")
            return
        rb, wb = _base(r), _base(w)
        if rb in ("record", "error") and wb in ("record", "error"):
            if _full(r).rsplit(".", 1)[-1] != _full(w).rsplit(".", 1)[-1] and w.get("name") not in (r.get("aliases") or []):
                problems.append(f"{path}: record 名が変わっています ({w.get('name')} → {r.get('name')})")
            wf = {f["name"]: f for f in w.get("fields", [])}
            for f in r.get("fields", []):
                p = f"{path}.{f['name']}" if path else f["name"]
                if f["name"] in wf:
                    can(f.get("type"), wf[f["name"]].get("type"), p, depth + 1)
                elif "default" not in f:
                    problems.append(f"{p}: 新しい項目に default がありません (古いデータを読めない)")
            return
        if rb == "enum" and wb == "enum":
            miss = [s for s in w.get("symbols", []) if s not in r.get("symbols", [])]
            if miss and "default" not in r:
                problems.append(f"{path}: enum の記号 {miss} が、削除されています (default もありません)")
            return
        if rb == "array" and wb == "array":
            can(r.get("items"), w.get("items"), f"{path}[]", depth + 1)
            return
        if rb == "map" and wb == "map":
            can(r.get("values"), w.get("values"), f"{path}{{}}", depth + 1)
            return
        if rb == "fixed" and wb == "fixed":
            if r.get("size") != w.get("size"):
                problems.append(f"{path}: fixed のサイズが変わっています")
            return
        if rb is None or wb is None or isinstance(r, dict) and isinstance(w, dict) and rb == wb and rb not in (
                "record", "error", "enum", "array", "map", "fixed"):
            lr = r.get("logicalType") if isinstance(r, dict) else None
            lw = w.get("logicalType") if isinstance(w, dict) else None
            if lr != lw or (lr == "decimal" and (r.get("precision"), r.get("scale")) != (w.get("precision"), w.get("scale"))):
                problems.append(f"{path}: logicalType が変わっています ({lw} → {lr})")
            return
        if rb == wb:
            lr = r.get("logicalType") if isinstance(r, dict) else None
            lw = w.get("logicalType") if isinstance(w, dict) else None
            if lr != lw:
                problems.append(f"{path}: logicalType が変わっています ({lw} → {lr})")
            return
        if (wb, rb) in _PROMOTE:
            return
        problems.append(f"{path}: 型が変わっています ({_label(w)} → {_label(r)})。読み書きできない組み合わせです")

    def _try(r, w, path, sink, depth):
        saved = list(problems)
        can(r, w, path, depth + 1)
        sink.extend(problems[len(saved):])
        del problems[len(saved):]

    can(reader, writer, "(root)")
    return problems


def _label(t):
    b = _base(t)
    if isinstance(t, dict) and t.get("logicalType"):
        return f"{b}:{t['logicalType']}"
    return b or json.dumps(t)[:40]
