import pytest
from utils import assert_search

from aiolocust.runner import Runner

try:
    from aiolocust.users.pw import PlaywrightUser
except ImportError:
    PlaywrightUser = object


@pytest.mark.skipif(condition=PlaywrightUser is object, reason="Playwright is not installed")
def test_runner(http_server, capteesys):
    class TestUser(PlaywrightUser):  # pyright: ignore
        async def run(self):
            await self.page.goto("https://www.microsoft.com/")
            await self.page.click("#uhfLogo > img", timeout=10000)
            await self.page.click("this_doesnt_exist", timeout=10)

    Runner([TestUser], 5, iterations=5).run_test()
    out, err = capteesys.readouterr()
    assert err == ""
    assert "Summary" in out
    assert_search(r" https://www.microsoft.com/[ ]+│[ ]+[5] .* \(0.0%\)", out)

    assert_search(r" #uhfLogo > img[ ]+│[ ]+[5] .* \(0.0%\)", out)
    assert "Error" in out
    assert_search(r"[5] .* Page.click: Timeout", out)
    assert_search(r'waiting for locator\("this_doesnt_exist"\)', out)
    assert "bar" not in out


async def test_context_cleanup_runs_when_user_code_raises(monkeypatch):
    import importlib
    import sys
    from types import ModuleType
    from unittest.mock import AsyncMock

    playwright = ModuleType("playwright")
    async_api = ModuleType("playwright.async_api")

    class FakePage:
        def __init__(self):
            self.close = AsyncMock()

    class FakeContext:
        def __init__(self, raw_page):
            self.new_page = AsyncMock(return_value=raw_page)
            self.close = AsyncMock()

    class FakeBrowser:
        def __init__(self, context):
            self.new_context = AsyncMock(return_value=context)

    setattr(async_api, "Page", FakePage)
    setattr(async_api, "async_playwright", lambda: None)
    setattr(playwright, "async_api", async_api)

    monkeypatch.setitem(sys.modules, "playwright", playwright)
    monkeypatch.setitem(sys.modules, "playwright.async_api", async_api)
    monkeypatch.delitem(sys.modules, "aiolocust.users.pw", raising=False)

    pw_module = importlib.import_module("aiolocust.users.pw")

    raw_page = FakePage()
    context = FakeContext(raw_page)
    browser = FakeBrowser(context)

    monkeypatch.setattr(pw_module, "playwright_instance", object())
    monkeypatch.setattr(pw_module, "browser_instance", browser)

    class TestUser(pw_module.PlaywrightUser):
        async def run(self):
            pass

    user = TestUser()

    with pytest.raises(RuntimeError, match="user run failed"):
        async with user.cm():
            raise RuntimeError("user run failed")

    raw_page.close.assert_awaited_once()
    context.close.assert_awaited_once()
