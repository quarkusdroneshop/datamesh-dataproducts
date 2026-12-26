import importlib.util
from pathlib import Path

spec = importlib.util.spec_from_file_location("check_tool", Path(__file__).parents[1] / "principles" / "check.py")
tool = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tool)

DOMAINS = {"web": "sales", "home": "homeoffice", "inv": "inventory"}
OWNERS = {"dataproduct-orders": "sales"}


def run(exceptions=(), **apps):
    return [(level, app) for level, app, _ in tool.check_connections(apps, DOMAINS, OWNERS, list(exceptions))]


def test_reading_raw_topic_of_another_domain_is_a_violation():
    found = run(web="mp.messaging.outgoing.a.topic=raw", home="%prod.mp.messaging.incoming.a.topic=shop-asite.raw")
    assert found == [("違反", "home")]


def test_writing_another_domains_data_product_is_a_violation():
    assert run(home="mp.messaging.outgoing.x.topic=dataproduct-orders") == [("違反", "home")]


def test_reading_a_data_product_and_dev_settings_are_fine():
    assert run(web="mp.messaging.outgoing.a.topic=raw",
               home="mp.messaging.incoming.b.topic=dataproduct-orders\n%dev.mp.messaging.incoming.a.topic=raw") == []


def test_exception_is_reported_as_exception():
    e = [{"app": "home", "topic": "raw", "reason": "ok"}]
    assert run(e, web="mp.messaging.outgoing.a.topic=raw", home="mp.messaging.incoming.a.topic=raw") == [("例外", "home")]


def test_remote_rest_url_needs_review():
    assert run(home='x.Client/mp-rest/url=http://inventory:8080\ny.Client/mp-rest/url=http://localhost:1') == [("要確認", "home")]


def test_api_url_read_in_code_needs_review():
    java = 'String v = System.getenv("INVENTORY_API_URL");\nSystem.getenv("LOG_LEVEL");'
    assert [(level, text.split(":")[0]) for level, _, text in tool.check_code("home", java)] == [("要確認", "INVENTORY_API_URL")]
