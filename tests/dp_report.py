"""検査の結果を、1 枚の HTML にする (標準ライブラリだけ。他のアプリのテストレポートと、同じ配色)。

出力: <outdir>/index.html   (Tekton の Task publish-test-report が、これを nginx で公開する)
"""
import datetime
import html
import re
from pathlib import Path

CSS = """
:root{--pass:#27ae60;--fail:#e74c3c;--skip:#f39c12;--bg:#f4f6f9;--card:#fff;--border:#dde3ec;--text:#2c3e50;--light:#7f8c8d;--accent:#3498db;--side:#1e2a3a}
*{box-sizing:border-box;margin:0;padding:0}
body{font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,'Hiragino Sans',sans-serif;background:var(--bg);color:var(--text);display:flex;min-height:100vh}
.side{width:230px;background:var(--side);color:#ecf0f1;flex-shrink:0;position:sticky;top:0;height:100vh;overflow:auto}
.logo{padding:20px 16px 16px;border-bottom:1px solid rgba(255,255,255,.1)}
.logo .p{font-size:12px;font-weight:700;color:var(--accent);letter-spacing:.5px;text-transform:uppercase}
.logo .m{font-size:16px;font-weight:600;color:#fff;margin-top:2px}
.logo .d{font-size:11px;color:#95a5a6;margin-top:4px;line-height:1.5}
.side a{display:flex;gap:8px;padding:9px 16px;font-size:13px;color:#bdc3c7;text-decoration:none}
.side a:hover{background:rgba(255,255,255,.08);color:#fff}
.side .b{margin-left:auto;font-size:10px;font-weight:700;padding:1px 6px;border-radius:10px;background:rgba(255,255,255,.12)}
.side .b.ng{color:#ff7675}.side .b.ok{color:#55efc4}.side .b.wn{color:#fdcb6e}
.main{flex:1;min-width:0}
.head{background:var(--card);border-bottom:1px solid var(--border);padding:20px 28px}
.head h1{font-size:20px;font-weight:600}.head p{font-size:13px;color:var(--light);margin-top:4px}
.content{padding:24px 28px}
section{margin-bottom:32px;scroll-margin-top:12px}
h2{font-size:16px;margin-bottom:12px}
.strip{display:grid;grid-template-columns:repeat(5,1fr);gap:14px;margin-bottom:28px}
.card{background:var(--card);border:1px solid var(--border);border-radius:10px;padding:16px}
.card .n{font-size:28px;font-weight:700}.card .l{font-size:12px;color:var(--light);margin-top:2px}
.ok{color:var(--pass)}.ng{color:var(--fail)}.wn{color:var(--skip)}
table{width:100%;border-collapse:collapse;background:var(--card);border:1px solid var(--border);border-radius:10px;overflow:hidden;font-size:13px}
th{background:#eef2f7;text-align:left;padding:9px 12px;font-weight:600;font-size:12px;color:var(--light)}
td{padding:8px 12px;border-top:1px solid var(--border);vertical-align:top}
td.num,th.num{text-align:right;font-variant-numeric:tabular-nums}
.badge{display:inline-block;font-size:11px;font-weight:700;padding:2px 8px;border-radius:10px;color:#fff}
.badge.ok{background:var(--pass)}.badge.ng{background:var(--fail)}.badge.wn{background:var(--skip)}.badge.sk{background:#95a5a6}
.verdict{display:inline-block;padding:6px 16px;border-radius:20px;color:#fff;font-weight:700;font-size:14px}
.verdict.ok{background:var(--pass)}.verdict.ng{background:var(--fail)}
code,pre{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:12px}
.msg{white-space:pre-wrap;word-break:break-word}
.loc{color:var(--light);font-size:12px;word-break:break-all}
pre{background:#1e2a3a;color:#dfe6e9;padding:14px;border-radius:10px;overflow:auto;max-height:420px}
.note{font-size:12px;color:var(--light);margin:8px 2px}
@media(max-width:900px){body{display:block}.side{display:none}.strip{grid-template-columns:repeat(2,1fr)}}
"""


def _e(x):
    return html.escape(str(x))


def _badge(e, w, skipped=False):
    if skipped:
        return '<span class="badge sk">省略</span>'
    if e:
        return f'<span class="badge ng">NG {e}</span>'
    if w:
        return f'<span class="badge wn">警告 {w}</span>'
    return '<span class="badge ok">OK</span>'


def _product_of(where):
    m = re.match(r"(?:dataproduct/)?(dataproduct-[\w-]+)/", where)
    return m.group(1) if m else None


LEVEL_LABEL = {"auto": ("ok", "自動 Sync"), "manual": ("wn", "人が判断"), "blocked": ("ng", "止める"), "unchanged": ("sk", "変更なし")}


def _gate_html(gate):
    if not gate:
        return ""
    dec = gate.get("decision", "unchanged")
    cls, label = LEVEL_LABEL.get(dec, ("sk", dec))
    rows = []
    for p, v in gate.get("products", {}).items():
        if v["level"] == "unchanged":
            continue
        c, lab = LEVEL_LABEL[v["level"]]
        why = "".join(f"<div class='msg'>{_e(r)}</div>" for r in v["reasons"]) or "<span class='note'>他に影響する変更は、ありません</span>"
        imp = "".join(
            f"<div class='loc'>{_e(i['kind'])}: " + _e(i.get('product', '') + ' ' + i.get('where', '') + (' (' + i['table'] + ')' if i.get('table') else '')) + "</div>"
            for i in v["impact"][:12]) or "<span class='note'>-</span>"
        apps = ", ".join(v["applications"]) or "-"
        rows.append(f"<tr><td><code>{_e(p)}</code><div class='loc'>{_e(apps)}</div></td><td><span class='badge {c}'>{lab}</span></td><td>{why}</td><td>{imp}</td></tr>")
    body = ("<table><tr><th>プロダクト / Application</th><th>判定</th><th>理由 (人が判断・止める)</th><th>影響を受ける側</th></tr>" + "".join(rows) + "</table>"
            if rows else "<p class='note'>変更されたプロダクトは、ありません。</p>")
    err = f"<p class='note'>判定できませんでした: {_e(gate['error'])}</p>" if gate.get("error") else ""
    return (f"<section id='gate'><h2>リリース可否 <span class='badge {cls}'>{label}</span></h2>"
            f"<p class='note'>比較元: {_e(gate.get('base'))} / 変更されたファイル {gate.get('changed_files', 0)} 件。"
            f"自動 Sync できるのは、他に影響しない変更だけです。それ以外は、OutOfSync のまま止めて、人が差分を見て Sync します。</p>{err}{body}</section>")


def write_html(outdir, *, records, categories, checked, root, strict=False, self_test_log=None, git_rev=None, site=None, gate=None):
    errs = [r for r in records if r[0] == "error"]
    warns = [r for r in records if r[0] == "warn"]
    failed = bool(errs or (strict and warns))
    products = sorted(p.name for p in (Path(root) / "dataproduct").glob("dataproduct-*") if p.is_dir())
    base = checked.get("_base")

    # 検査の種類ごと
    cat_rows = []
    for k, title in categories.items():
        e = sum(1 for r in errs if r[1] == k)
        w = sum(1 for r in warns if r[1] == k)
        skipped = k == "K" and not base
        cat_rows.append(f"<tr><td><b>{k}</b></td><td>{_e(title)}</td><td class='num'>{checked.get(k, 0)}</td>"
                        f"<td class='num'>{e}</td><td class='num'>{w}</td><td>{_badge(e, w, skipped)}</td></tr>")

    # プロダクトごと
    prod_rows = []
    for p in products:
        pe = [r for r in errs if _product_of(r[2]) == p]
        pw = [r for r in warns if _product_of(r[2]) == p]
        n_sql = len(list((Path(root) / "dataproduct" / p).rglob("*.sql")))
        n_avsc = len(list((Path(root) / "dataproduct" / p).rglob("*.avsc")))
        prod_rows.append(f"<tr><td><code>{_e(p)}</code></td><td class='num'>{n_avsc}</td><td class='num'>{n_sql}</td>"
                         f"<td class='num'>{len(pe)}</td><td class='num'>{len(pw)}</td><td>{_badge(len(pe), len(pw))}</td></tr>")
    other_e = [r for r in errs if _product_of(r[2]) is None]
    other_w = [r for r in warns if _product_of(r[2]) is None]
    if other_e or other_w:
        prod_rows.append(f"<tr><td>(プロダクトをまたぐ検査・複製・トピック)</td><td class='num'>-</td><td class='num'>-</td>"
                         f"<td class='num'>{len(other_e)}</td><td class='num'>{len(other_w)}</td><td>{_badge(len(other_e), len(other_w))}</td></tr>")

    def issues(rows, sev):
        if not rows:
            return f"<p class='note'>{'エラー' if sev == 'error' else '警告'}は、ありません。</p>"
        out = ["<table><tr><th>種類</th><th>場所</th><th>内容</th></tr>"]
        for _, cat, where, msg in rows:
            out.append(f"<tr><td><span class='badge {'ng' if sev == 'error' else 'wn'}'>{_e(cat)}</span></td>"
                       f"<td class='loc'>{_e(where)}</td><td class='msg'>{_e(msg)}</td></tr>")
        out.append("</table>")
        return "".join(out)

    st_html = ""
    st_badge = ""
    if self_test_log and Path(self_test_log).exists():
        log = Path(self_test_log).read_text(encoding="utf-8", errors="replace")
        m = re.search(r"Ran (\d+) tests?", log)
        ok = bool(re.search(r"^OK\b", log, re.M))
        n_tests = m.group(1) if m else "?"
        skipped = re.search(r"skipped=(\d+)", log)
        st_badge = f'<span class="badge {"ok" if ok else "ng"}">{"OK" if ok else "NG"}</span>'
        st_html = (f"<section id='selftest'><h2>検査自体のテスト {st_badge}</h2>"
                   f"<p class='note'>欠陥を入れて、検査が検出することを確かめるテスト: {n_tests} 件"
                   f"{'、省略 ' + skipped.group(1) + ' 件 (複製や git が、環境に無いため)' if skipped else ''}</p>"
                   f"<pre>{_e(log.strip()[-4000:])}</pre></section>")

    now = datetime.datetime.now(datetime.timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")
    meta = f"{now}" + (f"<br>版: {_e(git_rev)}" if git_rev else "") + (f"<br>サイト: {_e(site)}" if site else "")
    verdict = "<span class='verdict ng'>NG — 問題があります</span>" if failed else "<span class='verdict ok'>OK — 問題は検出されていません</span>"
    total_checked = sum(v for k, v in checked.items() if k in categories and isinstance(v, int))
    nav = [("summary", "概要", "")] + ([("gate", "リリース可否", "")] if gate else []) + [("cats", "検査の種類", ""), ("products", "プロダクト別", ""),
           ("errors", "エラー", f"<span class='b ng'>{len(errs)}</span>" if errs else "<span class='b ok'>0</span>"),
           ("warns", "警告", f"<span class='b wn'>{len(warns)}</span>" if warns else "<span class='b ok'>0</span>")]
    if st_html:
        nav.append(("selftest", "検査自体のテスト", ""))
    nav_html = "".join(f"<a href='#{i}'>{t}{b}</a>" for i, t, b in nav)

    doc = f"""<!DOCTYPE html><html lang="ja"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>データプロダクト テストレポート</title><style>{CSS}</style></head><body>
<div class="side"><div class="logo"><div class="p">quarkusdroneshop</div><div class="m">データプロダクト</div><div class="d">{meta}</div></div>{nav_html}</div>
<div class="main"><div class="head"><h1>データプロダクトの静的な検査</h1>
<p>クラスタにも、ネットワークにも、触れない検査です。Avro・Flink SQL・Iceberg DDL・Trino のビューの、整合を確かめます。</p></div>
<div class="content">
<section id="summary"><p style="margin-bottom:16px">{verdict}{' <span class="note">(--strict: 警告も、失敗として扱う)</span>' if strict else ''}</p>
<div class="strip">
<div class="card"><div class="n">{len(products)}</div><div class="l">データプロダクト</div></div>
<div class="card"><div class="n">{total_checked}</div><div class="l">検査した項目</div></div>
<div class="card"><div class="n {'ng' if errs else 'ok'}">{len(errs)}</div><div class="l">エラー</div></div>
<div class="card"><div class="n {'wn' if warns else 'ok'}">{len(warns)}</div><div class="l">警告</div></div>
<div class="card"><div class="n">{checked.get('H', 0)}</div><div class="l">型を比べた列</div></div>
</div></section>
{_gate_html(gate)}
<section id="cats"><h2>検査の種類</h2><table><tr><th>種類</th><th>内容</th><th class="num">検査した数</th><th class="num">エラー</th><th class="num">警告</th><th>結果</th></tr>{''.join(cat_rows)}</table>
<p class="note">K (スキーマ進化) は、比較元の git の版 (--base) を渡したときだけ行います{f'。今回の比較元: {_e(base)}' if base else '。今回は、省略しました'}。</p></section>
<section id="products"><h2>プロダクト別</h2><table><tr><th>プロダクト</th><th class="num">Avro</th><th class="num">SQL</th><th class="num">エラー</th><th class="num">警告</th><th>結果</th></tr>{''.join(prod_rows)}</table></section>
<section id="errors"><h2>エラー ({len(errs)})</h2>{issues(errs, 'error')}</section>
<section id="warns"><h2>警告 ({len(warns)})</h2>{issues(warns, 'warn')}</section>
{st_html}
</div></div></body></html>"""
    out = Path(outdir)
    out.mkdir(parents=True, exist_ok=True)
    (out / "index.html").write_text(doc, encoding="utf-8")
    return out / "index.html"
