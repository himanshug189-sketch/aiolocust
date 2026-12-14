import asyncio
import ctypes
import sys
import threading
from abc import ABC, abstractmethod
from collections.abc import AsyncGenerator, Callable
from collections.abc import Coroutine as AbcCoroutine
from contextlib import asynccontextmanager
from functools import wraps
from importlib.metadata import version
from typing import Any, Concatenate, ParamSpec, TypeVar

from opentelemetry import trace
from pyrate_limiter import Duration, Limiter, Rate, StateBucket, TokenBucket

tracer = trace.get_tracer("aiolocust", version("aiolocust"))

# uvloop is faster than the default pure-python asyncio event loop
# so if it is installed, we're going to be using that one
try:
    import uvloop

    new_event_loop = uvloop.new_event_loop
except ImportError:
    new_event_loop = asyncio.new_event_loop


class User(ABC):
    host: str | None = None

    def __init__(self, runner: Runner | None = None) -> None:
        if runner and runner.host:
            self.host = runner.host
        self.runner: Runner = runner  # pyright: ignore[reportAttributeAccessIssue] # always set outside of unit testing
        self.running = True

    @abstractmethod
    def run(self) -> AbcCoroutine[Any, Any, None]: ...

    @asynccontextmanager
    async def cm(self) -> AsyncGenerator[None]:
        """Override this method if you need an async context manager around the run method"""
        yield


from aiolocust.runner import Runner
from aiolocust.users.http import HttpUser, LocustClientSession  # type: ignore # noqa: F401
from aiolocust.users.websocket import WebsocketUser  # type: ignore # noqa: F401


class _LimiterPortal:
    def __init__(self, rate: Rate) -> None:
        self._loop = asyncio.new_event_loop()
        self._ready = threading.Event()
        self._winmm: Any = getattr(ctypes, "windll").winmm if sys.platform == "win32" else None
        if self._winmm is not None:
            self._timer_resolution_lock = threading.Lock()

        self._thread = threading.Thread(
            target=self._run,
            args=(rate,),
            daemon=True,
        )
        self._thread.start()
        self._ready.wait()

    def _run(self, rate: Rate) -> None:
        asyncio.set_event_loop(self._loop)
        self._limiter = Limiter(
            StateBucket([rate], algorithm=TokenBucket()),
            buffer_ms=1,  # The default retry buffer is 50 ms, which throttles high rates.
        )
        self._ready.set()
        self._loop.run_forever()

    async def acquire(self, runner: Runner | None = None) -> bool:
        timer_resolution_requested = False
        if self._winmm is not None:
            with self._timer_resolution_lock:
                timer_resolution_requested = self._winmm.timeBeginPeriod(1) == 0

        cleanup_done = threading.Event()
        acquire_started = threading.Event()
        future = asyncio.run_coroutine_threadsafe(self._acquire(runner, cleanup_done, acquire_started), self._loop)
        try:
            try:
                return await asyncio.shield(asyncio.wrap_future(future))
            except asyncio.CancelledError:
                await asyncio.shield(asyncio.get_running_loop().run_in_executor(None, acquire_started.wait))
                future.cancel()
                await asyncio.shield(asyncio.get_running_loop().run_in_executor(None, cleanup_done.wait))
                raise
        finally:
            if timer_resolution_requested and self._winmm is not None:
                with self._timer_resolution_lock:
                    self._winmm.timeEndPeriod(1)

    async def _acquire(
        self,
        runner: Runner | None,
        cleanup_done: threading.Event,
        acquire_started: threading.Event,
    ) -> bool:
        acquire_started.set()
        acquire = asyncio.create_task(self._limiter.try_acquire_async("global"))
        tasks: list[asyncio.Task[Any]] = [acquire]
        shutdown = None

        if runner is not None:
            shutdown = asyncio.create_task(runner.wait_for_shutdown())
            tasks.append(shutdown)

        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            if shutdown is not None and shutdown.done():
                return False
            return acquire.result()
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            cleanup_done.set()

    def close(self) -> None:
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join()


def rate_limit(rate: int, duration: int | Duration = Duration.SECOND, burst: int = 3):
    limiter = _LimiterPortal(Rate(rate, duration, burst))
    P = ParamSpec("P")
    R = TypeVar("R")
    UserT = TypeVar("UserT", bound="User")
    if rate / int(duration) > 1:
        print("Warning: rate_limit does not work well for very high throughputs (>1000/s)")

    def decorate(
        func: Callable[Concatenate[UserT, P], AbcCoroutine[Any, Any, R]],
    ) -> Callable[Concatenate[UserT, P], AbcCoroutine[Any, Any, R | None]]:
        @wraps(func)
        async def wrapper(self: UserT, *args: P.args, **kwargs: P.kwargs) -> R | None:
            if not self.running:
                return None

            acquired = await limiter.acquire(self.runner)

            if acquired and self.running:
                return await func(self, *args, **kwargs)

        return wrapper

    return decorate
