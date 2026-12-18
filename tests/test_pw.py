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


async def test_chromium_certificate_validation_is_enabled_by_default(monkeypatch):
    import importlib
    import sys
    from types import ModuleType
    from unittest.mock import AsyncMock

    playwright = ModuleType("playwright")
    async_api = ModuleType("playwright.async_api")

    raw_page = type("FakePage", (), {"close": AsyncMock()})()
    context = type(
        "FakeContext",
        (),
        {
            "new_page": AsyncMock(return_value=raw_page),
            "close": AsyncMock(),
        },
    )()
    browser = type(
        "FakeBrowser",
        (),
        {"new_context": AsyncMock(return_value=context)},
    )()

    launch = AsyncMock(return_value=browser)
    chromium = type(
        "FakeChromium",
        (),
        {"launch": launch},
    )()
    playwright_instance = type("FakePlaywright", (), {"chromium": chromium})()
    factory = type(
        "FakePlaywrightFactory",
        (),
        {"start": AsyncMock(return_value=playwright_instance)},
    )()

    setattr(async_api, "Page", type("Page", (), {}))
    setattr(async_api, "async_playwright", lambda: factory)
    setattr(playwright, "async_api", async_api)

    monkeypatch.setitem(sys.modules, "playwright", playwright)
    monkeypatch.setitem(sys.modules, "playwright.async_api", async_api)
    monkeypatch.delitem(sys.modules, "aiolocust.users.pw", raising=False)

    pw_module = importlib.import_module("aiolocust.users.pw")

    class TestUser(pw_module.PlaywrightUser):
        async def run(self):
            pass

    async with TestUser().cm():
        pass

    launch_args = launch.call_args.kwargs["args"]
    assert "--ignore-certificate-errors" not in launch_args
