# テストの Pipeline (Tekton)

各サイトの `quarkusdroneshop-cicd` に、次の 2 つのイメージのミラー (ImageStream) が、先に必要です。
外部の署名サーバー (registry.access.redhat.com の sigstore) の障害 (HTTP 500) で、取得に失敗するのを避けるためです。

```bash
oc import-image git:latest        --from=registry.access.redhat.com/hi/git:latest            --confirm --reference-policy=local -n quarkusdroneshop-cicd
oc import-image python-311:latest --from=registry.access.redhat.com/ubi9/python-311:latest   --confirm --reference-policy=local -n quarkusdroneshop-cicd
```

その後:

```bash
oc apply -k pipeline/                    # Pipeline を入れる
oc create -f pipeline/pipelinerun.yaml   # 実行する
```
