#!/usr/bin/env python3
"""Apicurio Registry (Confluent 互換 API) に、スキーマを登録する。ArgoCD の Sync フック (Job) が、実行する。

ocpdeploy.sh の dataproducts_register_schemas と同じ登録 (subject の決め方も同じ) だが、次の点が違う:
  - 登録に失敗 (互換性の違反を含む) したら、**失敗で終わる**。Sync を止めるため。
    (古いスクリプトは、失敗を警告にして、続けていた)
  - 同じ内容が、すでに登録済みなら、成功 (冪等)。

環境変数: KEYCLOAK_TOKEN_URL REGISTRY_CLIENT_ID REGISTRY_CLIENT_SECRET APICURIO_REGISTRY_URL
引数: スキーマ (.avsc) の置き場所 (既定 /schemas)
"""
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

# ファイル名 → subject。Flink の SQL が参照する value.avro-confluent.subject と合わせる
# (tests/check_dataproducts.py の検査 J が、SQL との一致を確かめる)
SUBJECT_OVERRIDES = {
    "component-stock-event.avsc": "component-stock-events-value",
    "sales-trend.avsc": "sales-trends-value",
}


def subject_for(path):
    name = Path(path).name
    return SUBJECT_OVERRIDES.get(name, Path(name).stem + "-value")


def http(method, url, data=None, headers=None, timeout=30):
    req = urllib.request.Request(url, data=data, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace")


def get_token(token_url, client_id, client_secret):
    body = urllib.parse.urlencode({"grant_type": "client_credentials", "client_id": client_id, "client_secret": client_secret}).encode()
    status, text = http("POST", token_url, body, {"Content-Type": "application/x-www-form-urlencoded"})
    if status != 200:
        raise SystemExit(f"Keycloak のトークンを取れません (HTTP {status})")
    return json.loads(text)["access_token"]


def register(registry_url, token, subject, schema_text):
    url = f"{registry_url.rstrip('/')}/apis/ccompat/v6/subjects/{subject}/versions"
    body = json.dumps({"schema": schema_text}).encode()
    return http("POST", url, body, {"Authorization": f"Bearer {token}", "Content-Type": "application/vnd.schemaregistry.v1+json"})


def main(argv):
    directory = Path(argv[1] if len(argv) > 1 else "/schemas")
    env = {k: os.environ.get(k, "") for k in ("KEYCLOAK_TOKEN_URL", "REGISTRY_CLIENT_ID", "REGISTRY_CLIENT_SECRET", "APICURIO_REGISTRY_URL")}
    missing = [k for k, v in env.items() if not v]
    if missing:
        print(f"環境変数が足りません: {', '.join(missing)}", file=sys.stderr)
        return 2
    files = sorted(directory.glob("*.avsc"))
    if not files:
        print(f"スキーマがありません: {directory}", file=sys.stderr)
        return 2
    token = get_token(env["KEYCLOAK_TOKEN_URL"], env["REGISTRY_CLIENT_ID"], env["REGISTRY_CLIENT_SECRET"])
    failed = 0
    for f in files:
        subject = subject_for(f)
        status, text = register(env["APICURIO_REGISTRY_URL"], token, subject, f.read_text(encoding="utf-8"))
        if status == 200:
            print(f"OK   subject={subject} id={json.loads(text).get('id')} ({f.name})")
        else:
            failed += 1
            reason = "互換性の違反" if status == 409 else "スキーマが不正" if status == 422 else "失敗"
            print(f"NG   subject={subject} HTTP {status} {reason} ({f.name}): {text[:300]}", file=sys.stderr)
    if failed:
        print(f"{failed} 件の登録に失敗しました。Sync を止めます。", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
