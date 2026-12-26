#!/usr/bin/env python3
"""リリースの判定で止めた (blocked) データプロダクトを、Datamesh Console に知らせる (F-26)。

  python3 -I tests/notify_blocked.py target/test-report/release-gate.json

環境変数 CONSOLE_URL (api-change の送信先と同じ Secret の url)、CONSOLE_TOKEN。
CONSOLE_URL が無ければ、何もしない。送信に失敗しても、終了コードは 0 (検査の結果を変えない)。
"""
import json
import os
import sys
import urllib.request


def events(result, run=""):
    out = []
    for name, v in sorted(result.get("products", {}).items()):
        if v.get("level") != "blocked":
            continue
        reasons = "; ".join(v.get("reasons", [])[:3])
        out.append(dict(category="ci_gate_failure", ruleOrGateId="GATE-DATAPRODUCT-BLOCKED", severity="high",
                        dataProduct=name, summary=("配備の前の検査が止めた: " + reasons)[:300],
                        artifactRef=("pipelinerun:" + run) if run else ""))
    return out


def feedback_url(url):
    return url.rsplit("/api/watch/", 1)[0] + "/api/watch/feedback" if "/api/watch/" in url else ""


def main(argv):
    url = feedback_url(os.environ.get("CONSOLE_URL", ""))
    if not url:
        return 0
    try:
        with open(argv[1], encoding="utf-8") as f:
            todo = events(json.load(f), os.environ.get("PIPELINERUN_NAME", ""))
        for ev in todo:
            req = urllib.request.Request(url, data=json.dumps(ev, ensure_ascii=False).encode(), method="POST",
                                         headers={"Content-Type": "application/json"})
            if os.environ.get("CONSOLE_TOKEN"):
                req.add_header("X-Console-Token", os.environ["CONSOLE_TOKEN"])
            with urllib.request.urlopen(req, timeout=15) as res:
                print("Console に知らせました:", ev["dataProduct"], res.status)
    except Exception as e:  # noqa: BLE001 - 知らせるだけなので、失敗しても続ける
        print("WARN: Console への通知に失敗しました (無視します):", type(e).__name__)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
