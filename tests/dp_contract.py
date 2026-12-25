"""公開前の検査 (G-01): データプロダクトの契約・所有者・品質条件が、OpenMetadata にそろっているか。

読み取りだけ。確認できないとき (接続できない・見つからない) は、不合格にする (安全側)。
OpenMetadata のデータプロダクトの名前は、ディレクトリ名から "dataproduct-" を除いたもの。
違うものは、contracts/openmetadata-names.json ({"dataproduct-x": "OpenMetadata の名前"}) に書く。
"""
import json
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

# 管理項目がそろっているかだけの規則は、品質条件に数えない (openmetadata-bulk-contract.py が追加するもの)
ADMIN_RULES = {"owner-is-set", "description-is-set", "domain-is-set"}
NAMES_FILE = "contracts/openmetadata-names.json"


def om_name(root, product):
    f = Path(root) / NAMES_FILE
    names = json.loads(f.read_text(encoding="utf-8")) if f.exists() else {}
    return names.get(product, product.removeprefix("dataproduct-"))


def http_get(base, token):
    def get(path):
        req = urllib.request.Request(f"{base.rstrip('/')}/api/v1/{path}", headers={"Authorization": f"Bearer {token}"})
        with urllib.request.urlopen(req, timeout=30) as r:
            return json.load(r)
    return get


def missing(get, name):
    """→ 足りないものの一覧。空なら合格。"""
    try:
        dp = get(f"dataProducts/name/{urllib.parse.quote(name, safe='')}?fields=owners")
        c = get(f"dataContracts/entity?entityId={dp['id']}&entityType=dataProduct&fields=*")
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return [f"OpenMetadata に、データプロダクトか契約がありません ({name})"]
        return [f"OpenMetadata で確認できません (HTTP {e.code})"]
    except Exception as e:  # noqa: BLE001
        return [f"OpenMetadata で確認できません ({type(e).__name__})"]
    out = []
    if not dp.get("owners"):
        out.append("所有者がありません")
    rules = [s for s in c.get("semantics") or [] if s.get("enabled", True) and s.get("name") not in ADMIN_RULES]
    if not rules and not c.get("qualityExpectations"):
        out.append("品質条件がありません")
    return out


def checker(root, base_url, token):
    """→ プロダクト → 足りないものの一覧"""
    get = http_get(base_url, token)
    return lambda product: missing(get, om_name(root, product))
