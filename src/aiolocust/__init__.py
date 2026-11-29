import asyncio
import ctypes
import sys
import threading
from abc import ABC, abstractmethod
from collections.abc import AsyncGenerator, Callable
from collections.abc import Coroutine as AbcCoroutine
from concurrent.futures import Future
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
        self.runner: Runner | None = runner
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
        self._pending_lock = threading.Lock()
        self._pending: set[Future[bool]] = set()
        self._shutdown_requested = False
        self._timer_resolution_requested = False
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

    async def acquire(self):
        if self._winmm is not None:
            with self._timer_resolution_lock:
                if self._winmm is not None and not self._timer_resolution_requested:
                    # Windows asyncio timers need 1ms resolution to sustain high-rate permits.
                    self._timer_resolution_requested = self._winmm.timeBeginPeriod(1) == 0
        with self._pending_lock:
            if self._shutdown_requested:
                return False
            future = asyncio.run_coroutine_threadsafe(self._acquire(), self._loop)
            self._pending.add(future)

        try:
            return await asyncio.wrap_future(future)
        except asyncio.CancelledError:
            task = asyncio.current_task()
            if task is not None and task.cancelling():
                future.cancel()
                raise
            return False
        finally:
            with self._pending_lock:
                self._pending.discard(future)

    async def _acquire(self) -> bool:
        return await self._limiter.try_acquire_async("global")

    def request_shutdown(self) -> None:
        if self._winmm is not None:
            with self._timer_resolution_lock:
                winmm = self._winmm
                if winmm is not None and self._timer_resolution_requested:
                    winmm.timeEndPeriod(1)
                    self._timer_resolution_requested = False
                self._winmm = None
        with self._pending_lock:
            self._shutdown_requested = True
            pending = tuple(self._pending)

        for future in pending:
            future.cancel()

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
                if self.runner is not None and not self.runner.running:
                    limiter.request_shutdown()
                return None

            if self.runner is not None:
                registered = getattr(self, "_rate_limit_shutdown_limiters", None)
                if registered is None:
                    registered = set()
                    setattr(self, "_rate_limit_shutdown_limiters", registered)

                if limiter not in registered:
                    registered.add(limiter)
                    self.runner.add_shutdown_callback(limiter.request_shutdown)

            acquired = await limiter.acquire()

            if acquired and self.running:
                return await func(self, *args, **kwargs)

        return wrapper

    return decorate
