import asyncio
import time
from typing import cast

import pytest
from opentelemetry.trace import StatusCode

from aiolocust import HttpUser, WebsocketUser


async def user_loop(user_instance):  # this is basically copied from runner.user_loop()
    async with user_instance.cm():
        await user_instance.run()


async def test_basic(websocket_server, span_exporter):
    received = asyncio.Queue()

    async def handler(ws):
        # engineIO type handshake
        await ws.send('0{"sid": "abcd123"}')
        async for message in ws:
            await received.put(message)
            if message == "40":
                await ws.send('40{"sid":"something"}')
                await asyncio.sleep(0.01)
                await ws.send("2")

    url = await websocket_server(handler)

    class BasicUser(WebsocketUser):
        host = url

        async def on_start(self):
            await self.connect()
            message = cast(str, await self.websocket.recv())
            assert message.startswith('0{"sid"')
            await self.websocket.send("40")
            message = cast(str, await self.websocket.recv())
            assert message.startswith("40")

        async def receive(self):
            async for message in self.websocket:
                s = str(message)
                if s == "2":
                    await self.websocket.send("3")  # heartbeat response
                elif s.startswith("42["):
                    pass
                else:
                    print(f"Unknown message received: {s}")

        async def send(self):
            for _ in range(5):  # usually this is just a while True but here we want the run to terminate
                await self.websocket.send(f'42["ping",{{"ts":{time.time_ns()}}}]')
                await asyncio.sleep(0.1)

    await user_loop(BasicUser())

    spans = span_exporter.get_finished_spans()
    assert len(spans) == 1
    assert spans[0].name == "websocket.connect"
    assert received.qsize() == 7

    while True:
        try:
            message = received.get_nowait()
            assert message == "40" or message == "3" or message.startswith('42["ping",')
        except asyncio.QueueEmpty:
            break


async def test_websocket_user_bad_host(span_exporter):
    class BasicUser(WebsocketUser):
        host = "ws://localhost:6666"

        async def receive(self):
            pass

        async def send(self):
            pass

    with pytest.raises(OSError):
        await user_loop(BasicUser())

    spans = span_exporter.get_finished_spans()
    assert len(spans) == 1
    assert spans[0].name == "websocket.connect"
    assert spans[0].status.status_code == StatusCode.ERROR


async def test_websocketuser_httpuser_combo(websocket_server, http_server, span_exporter):
    received = asyncio.Queue()

    async def handler(ws):
        # engineIO type handshake
        await ws.send('0{"sid": "abcd123"}')
        async for message in ws:
            await received.put(message)
            if message == "40":
                await ws.send('40{"sid":"something"}')
                await asyncio.sleep(0.01)
                await ws.send("2")

    url = await websocket_server(handler)

    class BasicUser(WebsocketUser, HttpUser):
        host = url

        async def on_start(self):
            async with self.client.get("http://localhost:8081/") as resp:
                pass
            await self.connect(
                additional_attributes={"foo": "bar"},
            )
            message = cast(str, await self.websocket.recv())
            assert message.startswith('0{"sid"')
            await self.websocket.send("40")
            message = cast(str, await self.websocket.recv())
            assert message.startswith("40")

        async def receive(self):
            async for message in self.websocket:
                pass

        async def send(self):
            await asyncio.sleep(0.1)

    await user_loop(BasicUser())

    spans = span_exporter.get_finished_spans()
    assert len(spans) == 2
    assert spans[0].name == "GET http://localhost:8081/"
    assert spans[1].name == "websocket.connect"
    assert spans[1].attributes["foo"] == "bar"
    assert received.qsize() == 1
    assert received.get_nowait() == "40"


async def test_websocketuser_httpuser_combo_failures(websocket_server, http_server, span_exporter):
    received = asyncio.Queue()

    async def handler(ws):
        # engineIO type handshake
        await ws.send('0{"sid": "abcd123"}')
        async for message in ws:
            await received.put(message)
            if message == "40":
                await ws.send('40{"sid":"something"}')
                await asyncio.sleep(0.01)
                await ws.send("2")

    url = await websocket_server(handler)

    class BasicUser(WebsocketUser, HttpUser):
        host = url

        async def receive(self):
            async for message in self.websocket:
                pass

        async def send(self):
            async with self.client.get("http://localhost:8081/") as resp:
                pass
            assert False, "foo"

    await user_loop(BasicUser())

    spans = span_exporter.get_finished_spans()
    assert len(spans) == 2
    assert spans[0].name == "websocket.connect"
    assert spans[1].name == "GET http://localhost:8081/"


async def test_wss_connection_keeps_hostname_verification_enabled(monkeypatch):
    from ssl import SSLContext

    import aiolocust.users.websocket as websocket_module

    captured = {}

    async def fake_connect(url, **kwargs):
        captured["ssl"] = kwargs["ssl"]
        return object()

    def create_ssl_context(protocol: int) -> SSLContext:
        return SSLContext(protocol)

    monkeypatch.setattr(
        websocket_module.truststore,
        "SSLContext",
        create_ssl_context,
    )
    monkeypatch.setattr(websocket_module, "connect", fake_connect)

    class BasicUser(WebsocketUser):
        async def receive(self):
            pass

        async def send(self):
            pass

    user = BasicUser()
    await user.connect("wss://localhost:443")

    assert captured["ssl"].check_hostname is True
