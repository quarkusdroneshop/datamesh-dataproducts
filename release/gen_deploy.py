#!/usr/bin/env python3
"""プロダクトの ArgoCD 用ファイルを、生成する (標準ライブラリだけ)。

  python3 release/gen_deploy.py dataproduct-order-events --sites asite [--topics <KafkaTopic の YAML>]

生成するもの (すでにあれば、上書き):
  dataproduct/<product>/kustomization.yaml      SQL とスキーマの ConfigMap と、リリース用の Job (基本)
  dataproduct/<product>/deploy/jobs.yaml                スキーマ登録の Job (wave 1) と、ジョブ入れ替えの Job (wave 2, SQL ごと)
                                                (flink/*.sql が無いプロダクトは、スキーマ登録の Job だけ)
  dataproduct/<product>/deploy/topics.yaml                KafkaTopic (--topics を渡したとき)
  sites/<site>/<product 名 (dataproduct- なし)>/kustomization.yaml   サイトごとの値 (トピック名など) の ConfigMap
                                                (base の外に置く: base の中に置くと、kustomize が循環と判断する)
  dataproduct/<product>/deploy/argocd/application-<site>.yaml        手動 Sync の Application

tests/test_release_deploy.py が、生成したファイルが、この生成器の出力と一致することを確かめる (手で直して、ずれるのを防ぐ)。
"""
import argparse
import re
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PRODUCTS_DIR = "dataproduct"        # プロダクトは、dataproduct/dataproduct-<名前>/ に置く
REPO_URL = "https://github.com/nmushino/datamesh-dataproducts.git"
NAMESPACE = "quarkusdroneshop-demo"

# サイトごとの値。ocpdeploy.sh の dataproducts_submit_flink_jobs の case 文と、同じ (そちらが、元)
SITES = {
    "asite": {"ORDERS_IN_TOPIC": "orders-in", "ORDERS_UP_TOPIC": "shop-bsite.orders-up", "EIGHTY_SIX_TOPIC": "shop-bsite.eighty-six",
              "ORDER_EVENTS_TOPIC": "dataproduct-order-events", "INVENTORY_EVENTS_TOPIC": "dataproduct-inventory-events"},
    "bsite": {"ORDERS_IN_TOPIC": "shop-asite.orders-in", "ORDERS_UP_TOPIC": "orders-up", "EIGHTY_SIX_TOPIC": "eighty-six",
              "ORDER_EVENTS_TOPIC": "shop-asite.dataproduct-order-events", "INVENTORY_EVENTS_TOPIC": "dataproduct-inventory-events"},
    "csite": {"ORDERS_IN_TOPIC": "shop-asite.orders-in", "ORDERS_UP_TOPIC": "shop-bsite.orders-up", "EIGHTY_SIX_TOPIC": "shop-bsite.eighty-six",
              "ORDER_EVENTS_TOPIC": "shop-asite.dataproduct-order-events", "INVENTORY_EVENTS_TOPIC": "shop-asite.dataproduct-inventory-events",
              # order-events を、A のミラーから読むので、A の Registry で読む。URL は Sandbox ごとに変わる (変えたら、再生成する)。
              "ORDER_EVENTS_REGISTRY_URL": "http://droneshop-apicurioregistry-kafkasql.quarkusdroneshop-demo.router-default.apps.ocp.rsghw.sandbox3304.opentlc.com"},
}
# bsite は、SQL が ${ORDER_EVENTS_REGISTRY_URL} を使うプロダクトにだけ、A の Registry URL を足す
# (order-events を、A のミラー (shop-asite.*) から読む。ミラーの schema-id は、A の Registry のもの)。
# inventory-events は、bsite 自身が出すので、自分の Registry でよい (flink_submit.sh が、補う)。URL は Sandbox ごとに変わる (変えたら、再生成する)。
BSITE_ORDER_EVENTS_REGISTRY_URL = "http://droneshop-apicurioregistry-kafkasql.quarkusdroneshop-demo.router-default.apps.ocp.rsghw.sandbox3304.opentlc.com"
COMMON_ENV = {"ICEBERG_REST_CATALOG_URL": "http://dataproducts-lakekeeper:8181/catalog", "FLINK_REST_HOST": "dataproducts-flink-rest"}
PY_IMAGE = "registry.access.redhat.com/ubi9/python-311:latest"
FLINK_IMAGE = "apache/flink:1.19-java17"


def short(product):
    return product.removeprefix("dataproduct-")


def kustomization(product, sqls, schemas, has_topics):
    s = short(product)
    res = ["  - deploy/jobs.yaml"] + (["  - deploy/topics.yaml"] if has_topics else [])
    sql_files = "".join(f"      - flink/{p.name}\n" for p in sqls)
    schema_files = "".join(f"      - schema/{p.name}\n" for p in schemas)
    sql_gen = f"""  - name: {s}-sql          # 内容が変わると、名前が変わる → Job が、作り直される
    files:
{sql_files.rstrip()}
""" if sqls else ""
    return f"""# ArgoCD 用 (生成: release/gen_deploy.py。手で直さない)。サイトごとの値は、sites/<site>/<product> にある。
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
namespace: {NAMESPACE}
resources:
{chr(10).join(res)}
configMapGenerator:
{sql_gen}  - name: {s}-schemas
    files:
{schema_files.rstrip()}
generatorOptions:
  labels:
    app.kubernetes.io/part-of: quarkusdroneshop
    quarkusdroneshop.io/dataproduct: {product}
"""


def jobs(product, sqls):
    s = short(product)
    out = [f"""# 生成: release/gen_deploy.py。手で直さない。
# Sync の順序: wave 0 = ConfigMap / KafkaTopic → wave 1 = スキーマ登録 → wave 2 = ジョブの入れ替え (SQL ごと)
apiVersion: batch/v1
kind: Job
metadata:
  name: {s}-register-schemas
  annotations:
    argocd.argoproj.io/hook: Sync
    argocd.argoproj.io/hook-delete-policy: BeforeHookCreation
    argocd.argoproj.io/sync-wave: "1"
spec:
  backoffLimit: 0           # 失敗したら、すぐに Sync を止める (再試行しない)
  ttlSecondsAfterFinished: 86400
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: register
          image: {PY_IMAGE}
          command: ["python3", "/scripts/register_schemas.py", "/schemas"]
          envFrom:
            - secretRef: {{name: dataproducts-flink-auth}}
          volumeMounts:
            - {{name: scripts, mountPath: /scripts}}
            - {{name: schemas, mountPath: /schemas}}
      volumes:
        - name: scripts
          configMap: {{name: dp-release-scripts}}
        - name: schemas
          configMap: {{name: {s}-schemas}}"""]
    for p in sqls:
        stem = p.stem
        # 仮名化する SQL は、秘密の値が必須 (optional にしない)
        pseudonym = ("\n            - {name: PSEUDONYM_SECRET, valueFrom: {secretKeyRef: "
                     "{name: dataproducts-pseudonym, key: secret}}}") if "${PSEUDONYM_SECRET}" in p.read_text() else ""
        out.append(f"""---
apiVersion: batch/v1
kind: Job
metadata:
  name: {s}-submit-{stem}
  annotations:
    argocd.argoproj.io/hook: Sync
    argocd.argoproj.io/hook-delete-policy: BeforeHookCreation
    argocd.argoproj.io/sync-wave: "2"
spec:
  backoffLimit: 0
  ttlSecondsAfterFinished: 86400
  template:
    spec:
      restartPolicy: Never
      initContainers:
        - name: prepare       # 同名の実行中のジョブを止め (セーブポイント付き)、再開の SQL を書く
          image: {PY_IMAGE}
          command: ["python3", "/scripts/flink_replace.py"]
          env:
            - {{name: SQL_IN, value: /sql/{p.name}}}
            - {{name: SQL_OUT, value: /work/job.sql}}
            - {{name: FLINK_REST, value: "http://dataproducts-flink-rest:8081"}}
            - {{name: MODE, value: savepoint}}      # cancel にすると、状態を引き継がず、止めるだけ{pseudonym}
          volumeMounts:
            - {{name: scripts, mountPath: /scripts}}
            - {{name: sql, mountPath: /sql}}
            - {{name: work, mountPath: /work}}
      containers:
        - name: submit
          image: {FLINK_IMAGE}
          command: ["sh", "/scripts/flink_submit.sh"]
          envFrom:
            - configMapRef: {{name: {s}-site-env}}
          env:
            - {{name: KAFKA_BOOTSTRAP_URLS, valueFrom: {{secretKeyRef: {{name: dataproducts-flink-auth, key: KAFKA_BOOTSTRAP_URLS}}}}}}
            - {{name: APICURIO_REGISTRY_URL, valueFrom: {{secretKeyRef: {{name: dataproducts-flink-auth, key: APICURIO_REGISTRY_URL}}}}}}
            - {{name: AWS_ACCESS_KEY_ID, valueFrom: {{secretKeyRef: {{name: dataproducts-minio-auth, key: rootUser, optional: true}}}}}}
            - {{name: AWS_SECRET_ACCESS_KEY, valueFrom: {{secretKeyRef: {{name: dataproducts-minio-auth, key: rootPassword, optional: true}}}}}}
            - {{name: AWS_REGION, value: us-east-1}}
            - {{name: SQL_OUT, value: /work/job.sql}}{pseudonym}
          volumeMounts:
            - {{name: scripts, mountPath: /scripts}}
            - {{name: work, mountPath: /work}}
      volumes:
        - name: scripts
          configMap: {{name: dp-release-scripts}}
        - name: sql
          configMap: {{name: {s}-sql}}
        - name: work
          emptyDir: {{}}""")
    return "\n".join(out) + "\n"


def overlay(product, site, has_sql=True, sql_text=""):
    s = short(product)
    if not has_sql:     # スキーマ登録だけのプロダクト: ジョブを投入しないので、サイトごとの値は、要らない
        return f"""# 生成: release/gen_deploy.py。{site} の {product} は、スキーマ登録だけ (Flink ジョブなし)。サイトごとの値は、ない。
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
namespace: {NAMESPACE}
resources:
  - ../../../dataproduct/{product}
"""
    env = dict(SITES[site])
    env.update(COMMON_ENV)
    bsite_url = site == "bsite" and "${ORDER_EVENTS_REGISTRY_URL}" in sql_text
    if bsite_url:
        env["ORDER_EVENTS_REGISTRY_URL"] = BSITE_ORDER_EVENTS_REGISTRY_URL
    lits = "\n".join(f"      - {k}={v}" for k, v in sorted(env.items()))
    note = ("# asite は、自分の Registry を使う (flink_submit.sh が、APICURIO_REGISTRY_URL を補う)。\n" if site == "asite" else
            "# order-events は、A のミラーから読むので、A の Registry URL (ORDER_EVENTS_REGISTRY_URL) を入れてある。Sandbox を作り直したら、再生成する。\n" if bsite_url else
            "# 注意: order-events / inventory-events を、他サイトから読むには、asite の Registry URL が要る (サイトごとに変わる)。\n"
            "#   ORDER_EVENTS_REGISTRY_URL と INVENTORY_EVENTS_REGISTRY_URL を、下の literals に足すこと (ocpdeploy.sh の ASITE_APICURIO_REGISTRY_URL)。\n")
    return f"""# 生成: release/gen_deploy.py。{site} の値 (ocpdeploy.sh の dataproducts_submit_flink_jobs と、同じ)。
{note}apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
namespace: {NAMESPACE}
resources:
  - ../../../dataproduct/{product}
generatorOptions:
  disableNameSuffixHash: true      # Job が、名前で参照する (値が変わっても、Sync で Job が、作り直される)
configMapGenerator:
  - name: {s}-site-env
    literals:
{lits}
"""


def application(product, site):
    s = short(product)
    return f"""# {site} の {product}。自動 Sync は、設定しない。
# Pipeline (品質ゲート) が、通ったときだけ Sync する。通らなければ OutOfSync のまま止まり、人が差分を見て Sync する。
apiVersion: argoproj.io/v1alpha1
kind: Application
metadata:
  name: datamesh-{s}
  namespace: openshift-gitops
  annotations:
    quarkusdroneshop.io/quality-gate: "none"
  labels:
    quarkusdroneshop.io/dataproduct: {product}
spec:
  project: default
  source:
    repoURL: {REPO_URL}
    targetRevision: main
    path: sites/{site}/{s}
  destination:
    server: https://kubernetes.default.svc
    namespace: {NAMESPACE}
  syncPolicy:
    syncOptions:
      - PruneLast=true
"""


def generate(product, sites, topics=None, root=ROOT):
    """生成するファイルの {パス: 内容} を返す (書き込まない)"""
    pdir = Path(root) / PRODUCTS_DIR / product
    sqls = sorted((pdir / "flink").glob("*.sql"))
    schemas = sorted((pdir / "schema").glob("*.avsc"))
    if not sqls and not schemas:
        raise SystemExit(f"{product}/flink/*.sql も schema/*.avsc も、ありません")
    files = {pdir / "kustomization.yaml": kustomization(product, sqls, schemas, bool(topics) or (pdir / "deploy/topics.yaml").exists()),
             pdir / "deploy/jobs.yaml": jobs(product, sqls)}
    for site in sites:
        files[Path(root) / f"sites/{site}/{short(product)}/kustomization.yaml"] = overlay(product, site, bool(sqls), "".join(p.read_text(encoding="utf-8") for p in sqls))
        files[pdir / f"deploy/argocd/application-{site}.yaml"] = application(product, site)
    return files


def main(argv):
    ap = argparse.ArgumentParser()
    ap.add_argument("product")
    ap.add_argument("--sites", required=True, help="例: asite または bsite,csite")
    ap.add_argument("--topics", help="KafkaTopic の YAML (deploy/topics.yaml に、複製する)")
    a = ap.parse_args(argv)
    sites = a.sites.split(",")
    bad = [x for x in sites if x not in SITES]
    if bad:
        raise SystemExit(f"不明なサイト: {bad} (asite|bsite|csite)")
    if a.topics:
        dst = ROOT / PRODUCTS_DIR / a.product / "deploy/topics.yaml"
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(a.topics, dst)
    for path, text in generate(a.product, sites, a.topics).items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        print("生成:", path.relative_to(ROOT))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
