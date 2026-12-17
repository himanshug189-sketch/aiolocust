import os
import ssl
import time
from asyncio import Future
from collections.abc import AsyncGenerator, Coroutine
from contextlib import asynccontextmanager
from importlib.metadata import version
from time import perf_counter
from types import TracebackType
from typing import TYPE_CHECKING, Any

import aiohttp
from aiohttp import (
    ClientConnectorError,
    ClientResponse,
    ClientResponseError,
    ClientSession,
    ServerConnectionError,
)
from aiohttp.client import _RequestContextManager
from opentelemetry import context, metrics, trace
from opentelemetry.context import Context, Token  # type: ignore # Token exists, I promise
from opentelemetry.trace import Span, StatusCode

import aiolocust.config
from aiolocust import User, tracer

if TYPE_CHECKING:  # avoid circular import
    from aiolocust.runner import Runner


USER_AGENT = f"aiolocust/{version('aiolocust')} aiohttp/{version('aiohttp')}"

meter = metrics.get_meter("locust")
dns_histogram = meter.create_histogram(
    "dns.lookup.duration",
    unit="s",
    description="DNS lookup",
)
connection_histogram = meter.create_histogram(
    "locust.client.connection.create.duration",
    unit="s",
    description="Connection setup time (including DNS and TLS)",
)
bytes_downloaded_counter = meter.create_counter(
    "http.client.response.body.size", unit="By", description="Number of body bytes downloaded"
)
bytes_uploaded_counter = meter.create_counter(
    "http.client.request.body.size", unit="By", description="Number of body bytes uploaded (from Content-Length header)"
)


async def dns_start(session, ctx, params):  # noqa: ARG001
    ctx.dns_start = perf_counter()


async def dns_end(session, ctx, params):  # noqa: ARG001
    elapsed = perf_counter() - ctx.dns_start
    dns_histogram.record(elapsed)


async def connection_create_start(session, ctx, params):  # noqa: ARG001
    ctx.connection_start = perf_counter()


async def connection_create_end(session, ctx, params):  # noqa: ARG001
    elapsed = perf_counter() - ctx.connection_start
    connection_histogram.record(elapsed)


class HttpUser(User):
    """
    Base class for HTTP users.
    """

    session_kwargs: dict[str, Any] = {"timeout": aiohttp.ClientTimeout(60.0)}
    """
    Extra arguments to pass to aiohttp.ClientSession, e.g.
    ```python
    class TimeoutUser(HttpUser):
        session_kwargs = {
            "timeout": aiohttp.ClientTimeout(0.0001),
            "skip_auto_headers": {"User-Agent"},
        }
        ...
    ```
    """

    ssl_context: None | ssl.SSLContext = None
    """
    Used to create a custom TCPConnector for LocustClientSession,
    instead of having to pass `ssl=ssl_context` on each request.

    For example, to use OS-managed trust you could do something like this:
    ```python
    import truststore
    from aiolocust import HttpUser

    class MyUser(HttpUser):
        ssl_context = truststore.SSLContext(protocol=ssl.PROTOCOL_TLS_CLIENT)
        ...
    ```
    """

    client: LocustClientSession  # type: ignore[assignment] # always set in cm

    @asynccontextmanager
    async def cm(self) -> AsyncGenerator[None]:
        if aiolocust.config.connection_timings:
            trace_config = aiohttp.TraceConfig()
            trace_config.on_dns_resolvehost_start.append(dns_start)
            trace_config.on_dns_resolvehost_end.append(dns_end)
            trace_config.on_connection_create_start.append(connection_create_start)
            trace_config.on_connection_create_end.append(connection_create_end)
            trace_configs = [trace_config]
        else:
            trace_configs = None
        async with LocustClientSession(
            self.runner,
            self.host,
            connector=aiohttp.TCPConnector(ssl=self.ssl_context) if self.ssl_context else None,
            trace_configs=trace_configs,
            **self.session_kwargs,
        ) as self.client:
            yield


class LocustResponse(ClientResponse):
    def __init__(self, *args, **kwargs: dict[str, Any]) -> None:
        super().__init__(*args, **kwargs)
        self.error: Exception | bool | str | None = None
        self.bytes: bytes | None = None
        self.span: Span  # type: ignore


class LocustRequestContextManager(_RequestContextManager):
    def __init__(self, name: str | None, coro: Coroutine[Future[Any], None, ClientResponse]) -> None:
        super().__init__(coro)
        # slightly hacky way to get the URL, but passing it explicitly would be a mess
        # and it is only used for connection errors where the exception doesn't contain URL
        self.str_or_url: str = coro._coro.cr_frame.f_locals["str_or_url"]  # type: ignore
        self.method: str = coro._coro.cr_frame.f_locals["method"]  # type: ignore
        self._base_url: str | None = coro._coro.cr_frame.f_locals["self"]._base_url  # type: ignore
        self._resp: LocustResponse  # type: ignore
        self._token: Token[Context]
        self.span: Span
        self.start_time: int
        self.end_time: int | None = None
        self.name = name

    async def __aenter__(self) -> LocustResponse:
        self.start_time = time.time_ns()
        self.start_counter = time.perf_counter_ns()
        self.span = tracer.start_span(
            self.name or f"{self.method} {self.str_or_url}",
            kind=trace.SpanKind.CLIENT,
            start_time=self.start_time,
        )
        self.span.set_attribute("http.method", self.method)
        ctx = trace.set_span_in_context(self.span)
        self._token = context.attach(ctx)
        try:
            await super().__aenter__()
        except (ClientConnectorError, ClientResponseError, TimeoutError, ServerConnectionError) as e:
            if request_info := getattr(e, "request_info", None):
                url = str(request_info.url)
            else:
                url = self.str_or_url
            self.span.record_exception(e)
            self.span.set_status(StatusCode.ERROR, str(e) if str(e) else e.__class__.__name__)
            self.span.set_attribute("http.url", url)
            self.span.set_attribute("error.type", e.__class__.__name__)
            if isinstance(e, ClientResponseError):
                self.span.set_attribute("http.status", e.status)
            duration_ns = time.perf_counter_ns() - self.start_counter
            self.span.end(self.start_time + duration_ns)
            context.detach(self._token)
            raise
        else:
            try:
                self.span.set_attribute("http.url", str(super()._resp.url))
                self._resp.bytes = await self._resp.read()
                bytes_downloaded_counter.add(len(self._resp.bytes), {"name": self.name or self.method})
                # Track request body size from Content-Length header
                if content_length := super()._resp.request_info.headers.get("Content-Length"):
                    bytes_uploaded_counter.add(int(content_length), {"name": self.name or self.method})
                duration_ns = time.perf_counter_ns() - self.start_counter
                self.end_time = self.start_time + duration_ns
            except BaseException as e:
                self.span.record_exception(e)
                self.span.set_status(StatusCode.ERROR, str(e) or e.__class__.__name__)
                self.span.set_attribute("error.type", e.__class__.__name__)
                duration_ns = time.perf_counter_ns() - self.start_counter
                self.span.end(self.start_time + duration_ns)
                context.detach(self._token)
                raise
        self._resp.span = self.span
        return self._resp

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await super().__aexit__(exc_type, exc_val, exc_tb)
        if self._resp.error is None:  # no explicit value set in with-block
            try:
                self._resp.raise_for_status()
            except (ClientResponseError, ClientConnectorError) as e:
                self._resp.error = e
            if exc_val:  # overwrite if there was an explicit exception (e.g. an assert or crash)
                exc_val.exc_tb = exc_tb  # type: ignore # add traceback so we can add line number info to error summary
                self._resp.error = exc_val  # type: ignore
        if err := self._resp.error:
            if isinstance(err, AssertionError):
                tb: TracebackType = err.exc_tb  # type: ignore
                description = f"{str(err) or err.__class__.__name__} ({os.path.basename(tb.tb_frame.f_code.co_filename)}:{tb.tb_lineno})"
            else:
                description = str(err) or err.__class__.__name__
            self.span.set_status(StatusCode.ERROR, description)
            self.span.set_attribute("error.type", type(err).__name__)
            if isinstance(err, Exception):
                self.span.record_exception(err)
            else:
                # wrap plain strings in Exceptions. Callstack may be confusing, but it is better than nothing
                self.span.record_exception(Exception(err))
        self.span.set_attribute("http.status", self._resp.status)
        context.detach(self._token)
        self.span.end(self.end_time)


class LocustClientSession(ClientSession):
    def __init__(self, runner: Runner | None = None, base_url=None, **kwargs) -> None:
        self.runner: Runner = runner  # pyright: ignore[reportAttributeAccessIssue] # always set outside of unit testing
        headers = dict(kwargs.get("headers") or {})
        if not any(header.lower() == "user-agent" for header in headers):
            headers["User-Agent"] = USER_AGENT
        kwargs["headers"] = headers
        super().__init__(base_url=base_url, response_class=LocustResponse, **kwargs)

    # explicitly declare this to get the correct return type
    async def __aenter__(self) -> LocustClientSession:
        return self

    def get(self, url, *, name=None, **kwargs) -> LocustRequestContextManager:
        return LocustRequestContextManager(name, super().get(url, **kwargs))

    def post(self, url, *, name=None, **kwargs) -> LocustRequestContextManager:
        return LocustRequestContextManager(name, super().post(url, **kwargs))

    def options(self, url, *, name=None, **kwargs) -> LocustRequestContextManager:
        return LocustRequestContextManager(name, super().options(url, **kwargs))

    def head(self, url, *, name=None, **kwargs) -> LocustRequestContextManager:
        return LocustRequestContextManager(name, super().head(url, **kwargs))

    def put(self, url, *, name=None, **kwargs) -> LocustRequestContextManager:
        return LocustRequestContextManager(name, super().put(url, **kwargs))

    def patch(self, url, *, name=None, **kwargs) -> LocustRequestContextManager:
        return LocustRequestContextManager(name, super().patch(url, **kwargs))

    def delete(self, url, *, name=None, **kwargs) -> LocustRequestContextManager:
        return LocustRequestContextManager(name, super().delete(url, **kwargs))

    def request(self, method, url, *, name=None, **kwargs) -> LocustRequestContextManager:
        return LocustRequestContextManager(name, super().request(method, url, **kwargs))
