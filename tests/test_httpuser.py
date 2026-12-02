import asyncio
from types import SimpleNamespace
from unittest.mock import Mock

import aiohttp
import pytest
from pytest_httpserver import HTTPServer

from aiolocust import HttpUser


async def user_loop(user_instance):  # this is basically copied from runner.user_loop()
    async with user_instance.cm():
        await user_instance.run()


async def test_basic(httpserver: HTTPServer):
    httpserver.expect_request("/").respond_with_data("")

    class BasicUser(HttpUser):
        async def run(self):
            async with self.client.get(httpserver.url_for("/")) as resp:
                assert resp.status == 200

    await user_loop(BasicUser())


async def test_host_attribute(httpserver: HTTPServer):
    httpserver.expect_request("/").respond_with_data("")

    class BasicUser(HttpUser):
        host = f"http://{httpserver.host}:{httpserver.port}"

        async def run(self):
            async with self.client.get("/") as resp:
                assert resp.status == 200

    await user_loop(BasicUser())


async def test_kwargs_forwarded_to_session(httpserver: HTTPServer):
    httpserver.expect_request("/").respond_with_data("")

    class TimeoutUser(HttpUser):
        session_kwargs = {"timeout": aiohttp.ClientTimeout(0.0001)}

        async def run(self):
            async with self.client.get(httpserver.url_for("/")) as resp:
                pass

    with pytest.raises(asyncio.TimeoutError):
        await user_loop(TimeoutUser())


async def test_dns_duration_recorded_in_dns_histogram(monkeypatch):
    from aiolocust.users import http

    dns_histogram = Mock()
    connection_histogram = Mock()

    monkeypatch.setattr(http, "dns_histogram", dns_histogram)
    monkeypatch.setattr(http, "connection_histogram", connection_histogram)

    timestamps = iter([10.0, 10.25])
    monkeypatch.setattr(http, "perf_counter", lambda: next(timestamps))

    ctx = SimpleNamespace()

    await http.dns_start(None, ctx, None)
    await http.dns_end(None, ctx, None)

    dns_histogram.record.assert_called_once_with(0.25)
    connection_histogram.record.assert_not_called()


async def test_bytes_counters_recorded(monkeypatch, httpserver: HTTPServer):
    """Test that both bytes_downloaded_counter and bytes_uploaded_counter are recorded."""
    from aiolocust.users import http

    bytes_downloaded_counter = Mock()
    bytes_uploaded_counter = Mock()

    monkeypatch.setattr(http, "bytes_downloaded_counter", bytes_downloaded_counter)
    monkeypatch.setattr(http, "bytes_uploaded_counter", bytes_uploaded_counter)

    response_body = "Hello, World!"
    httpserver.expect_request("/").respond_with_data(response_body)

    class BasicUser(HttpUser):
        async def run(self):
            async with self.client.post(httpserver.url_for("/"), data="test body") as resp:
                assert resp.status == 200

    await user_loop(BasicUser())

    # Verify bytes_downloaded_counter was called with response body size
    bytes_downloaded_counter.add.assert_called_once_with(len(response_body), {"name": "POST"})
    # Verify bytes_uploaded_counter was called with request body size
    bytes_uploaded_counter.add.assert_called_once_with(len("test body"), {"name": "POST"})
