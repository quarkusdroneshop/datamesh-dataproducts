#!/usr/bin/env python3
"""Flink のジョブを、入れ替える準備をする。ArgoCD の Sync フック (Job の initContainer) が、実行する。

1. SQL から、ジョブの名前 (SET 'pipeline.name') を、取り出す (名前が無い・重複は、失敗)。
2. 実行中の同名のジョブを、セーブポイント付きで止める (MODE=savepoint)。または、そのまま止める (MODE=cancel)。
   同じ名前のジョブが、複数あると、どれを止めるべきか分からないので、失敗する (何も止めない)。
3. 止めたジョブのセーブポイントから、再開する SQL を書き出す。
   ジョブごとに、SET 'execution.savepoint.path' を、その名前の SET 'pipeline.name' の直前に入れる。
   セーブポイントが無いジョブには、RESET を入れる (前のジョブの値が、残らないように)。

環境変数: FLINK_REST (例 http://dataproducts-flink-rest:8081) / SQL_IN / SQL_OUT /
          MODE (savepoint|cancel, 既定 savepoint) / SAVEPOINT_DIR / TIMEOUT (秒, 既定 300) / DRY_RUN (true なら、止めない)
"""
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

SET_NAME = re.compile(r"""^\s*SET\s+'pipeline\.name'\s*=\s*'([^']*)'\s*;""", re.I)
SET_START = re.compile(r"^\s*(?:BEGIN\s+STATEMENT\s+SET|EXECUTE\s+STATEMENT\s+SET)\b", re.I)
INSERT = re.compile(r"^\s*INSERT\s+(?:INTO|OVERWRITE)\b", re.I)
END = re.compile(r"^\s*END\s*;", re.I)
NAME_OK = re.compile(r"^[a-z0-9][a-z0-9._/-]*$")


def job_names(sql):
    """tests/check_dataproducts.py の job_units と、同じ規則。名前の無いジョブは、ValueError"""
    names, pending, in_set = [], None, False
    for no, line in enumerate(sql.splitlines(), 1):
        if line.lstrip().startswith("--"):
            continue
        m = SET_NAME.match(line)
        if m:
            pending = m.group(1)
            continue
        if in_set:
            if END.match(line):
                in_set = False
            continue
        if SET_START.match(line) or INSERT.match(line):
            if not pending:
                raise ValueError(f"{no} 行目: ジョブに pipeline.name が、ありません")
            if not NAME_OK.match(pending):
                raise ValueError(f"{no} 行目: pipeline.name '{pending}' が、不正です")
            if pending in names:
                raise ValueError(f"{no} 行目: pipeline.name '{pending}' が、重複しています")
            names.append(pending)
            pending, in_set = None, bool(SET_START.match(line))
    return names


def render(sql, savepoints):
    """ジョブごとに、再開するセーブポイントの SET / RESET を入れた SQL を返す"""
    out = []
    for line in sql.splitlines():
        m = SET_NAME.match(line) if not line.lstrip().startswith("--") else None
        if m:
            sp = savepoints.get(m.group(1))
            out.append(f"SET 'execution.savepoint.path' = '{sp}';" if sp else "RESET 'execution.savepoint.path';")
        out.append(line)
    return "\n".join(out) + "\n"


class Flink:
    def __init__(self, base, timeout=30):
        self.base, self.timeout = base.rstrip("/"), timeout

    def call(self, method, path, body=None):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.base + path, data=data, method=method, headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                text = r.read().decode()
                return json.loads(text) if text else {}
        except urllib.error.HTTPError as e:
            raise RuntimeError(f"{method} {path}: HTTP {e.code} {e.read().decode('utf-8', 'replace')[:200]}")

    def running(self):
        return [j for j in self.call("GET", "/jobs/overview")["jobs"] if j["state"] in ("RUNNING", "RESTARTING", "CREATED", "FAILING")]

    def stop_with_savepoint(self, jid, directory, timeout):
        trig = self.call("POST", f"/jobs/{jid}/stop", {"targetDirectory": directory, "drain": False})["request-id"]
        end = time.time() + timeout
        while time.time() < end:
            st = self.call("GET", f"/jobs/{jid}/savepoints/{trig}")
            if st["status"]["id"] == "COMPLETED":
                op = st["operation"]
                if "failure-cause" in op:
                    raise RuntimeError(f"セーブポイントに失敗: {str(op['failure-cause'])[:200]}")
                return op["location"]
            time.sleep(1)
        raise RuntimeError(f"セーブポイントが、{timeout} 秒で終わりません (job {jid})")

    def cancel(self, jid, timeout):
        self.call("PATCH", f"/jobs/{jid}?mode=cancel")
        end = time.time() + timeout
        while time.time() < end:
            if self.call("GET", f"/jobs/{jid}")["state"] in ("CANCELED", "FINISHED", "FAILED"):
                return
            time.sleep(1)
        raise RuntimeError(f"ジョブが、{timeout} 秒で止まりません (job {jid})")


def main():
    env = os.environ.get
    sql = open(env("SQL_IN", "/sql/job.sql"), encoding="utf-8").read()
    try:
        names = job_names(sql)
    except ValueError as e:
        print(f"NG {e}", file=sys.stderr)
        return 1
    if not names:
        print("NG SQL に、ジョブがありません", file=sys.stderr)
        return 1
    mode, timeout = env("MODE", "savepoint"), int(env("TIMEOUT", "300"))
    if mode not in ("savepoint", "cancel"):
        print(f"NG MODE は、savepoint か cancel: {mode}", file=sys.stderr)
        return 2
    flink = Flink(env("FLINK_REST", "http://dataproducts-flink-rest:8081"))
    by_name = {}
    for j in flink.running():
        by_name.setdefault(j["name"], []).append(j["jid"])
    dup = {n: ids for n, ids in by_name.items() if n in names and len(ids) > 1}
    if dup:
        for n, ids in dup.items():
            print(f"NG 同名のジョブが、複数あります (どれを止めるか決められない): {n} {ids}", file=sys.stderr)
        print("   一度だけ、手で整理してください (README の『初回の移行』を参照)。何も止めていません。", file=sys.stderr)
        return 1
    targets = {n: by_name[n][0] for n in names if n in by_name}
    print(f"ジョブ {len(names)} 本 / 実行中の同名 {len(targets)} 本 / MODE={mode}")
    savepoints = {}
    if env("DRY_RUN", "false") == "true":
        print("DRY_RUN: 止めません。止める対象:", ", ".join(targets) or "(なし)")
    else:
        directory = env("SAVEPOINT_DIR", "s3://dataproducts/flink-savepoints")
        for n, jid in targets.items():
            try:
                if mode == "savepoint":
                    savepoints[n] = flink.stop_with_savepoint(jid, directory, timeout)
                    print(f"停止 {n} -> {savepoints[n]}")
                else:
                    flink.cancel(jid, timeout)
                    print(f"取消 {n}")
            except RuntimeError as e:
                done = ", ".join(f"{k}={v}" for k, v in savepoints.items())
                print(f"NG {n}: {e}\n   すでに止めたジョブのセーブポイント: {done or '(なし)'}", file=sys.stderr)
                return 1
    open(env("SQL_OUT", "/work/job.sql"), "w", encoding="utf-8").write(render(sql, savepoints))
    return 0


if __name__ == "__main__":
    sys.exit(main())
