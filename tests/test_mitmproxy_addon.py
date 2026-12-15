import importlib.util
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace


def test_authorization_header_is_not_written_to_generated_locustfile(tmp_path, monkeypatch):
    output = tmp_path / "locustfile.py"
    secret = "Bearer test-secret-token"

    monkeypatch.setenv("LOCUST_LOCUSTFILE", str(output))
    monkeypatch.setenv("LOCUST_IGNORED_URLS", "https://ignored.invalid/")
    monkeypatch.delenv("LOCUST_IGNORED_HEADERS", raising=False)
    monkeypatch.delenv("LOCUST_EXTRA_IGNORED_HEADERS", raising=False)

    mitmproxy = ModuleType("mitmproxy")
    setattr(mitmproxy, "http", SimpleNamespace(HTTPFlow=object))
    monkeypatch.setitem(sys.modules, "mitmproxy", mitmproxy)

    addon_path = Path(__file__).parents[1] / "src/aiolocust/mitmproxy_addon.py"
    spec = importlib.util.spec_from_file_location("mitmproxy_addon_test", addon_path)
    assert spec is not None
    assert spec.loader is not None

    addon = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(addon)

    flow = SimpleNamespace(
        request=SimpleNamespace(
            method="GET",
            url="https://example.com/api",
            headers={"Authorization": secret},
            content=b"",
        )
    )

    addon.addons[0].response(flow)

    generated = output.read_text()
    assert secret not in generated
    assert "Authorization" not in generated
