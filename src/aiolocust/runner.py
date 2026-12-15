import asyncio
import io
import json
import logging
import math
import os
import signal
import socket
import sys
import threading
import time
import warnings
from concurrent.futures import Future
from concurrent.futures import TimeoutError as FutureTimeoutError
from datetime import datetime
from pathlib import Path
from typing import Any

from aiohttp import ClientOSError, ClientResponseError
from opentelemetry import _logs, metrics
from rich.console import Console

from aiolocust import User, errortracker, events, new_event_loop, stats
from aiolocust.datatypes import SafeCounter, Stage
from aiolocust.errortracker import record_error
from aiolocust.otel import configure_telemetry

logger = logging.getLogger(__name__)
meter = metrics.get_meter("locust")
current_users_gauge = meter.create_gauge(
    # note: While shutting down a user, it will not be counted, so during its final iteration it may still produce requests even though it is not counted here.
    "locust.current_users",
    unit="{user}",
    description="Currently active Locust Users",
)

# Some exceptions will be raised by user code trigger a restart of the run method without propagating it further.
EXPECTED_ERRORS = (ClientOSError, AssertionError, TimeoutError, ClientResponseError, socket.gaierror)
try:
    # Gotta do some special logic for Playwright, because it is an optional dependency.
    import playwright.async_api  # pyright: ignore[reportMissingImports]

    EXPECTED_ERRORS += (playwright.async_api.TimeoutError,)  # pyright: ignore[reportConstantRedefinition]
except ImportError:
    pass


# We're going to inherit from ClientSession, even though it is considered internal,
# Because we dont want to take the performance hit and typing issues of wrapping every method
warnings.filterwarnings(
    action="ignore",
    message=".*Inheritance .* from ClientSession is discouraged.*",
    category=DeprecationWarning,
    module="aiolocust",
)


if sys._is_gil_enabled():
    # Note: logging has not yet been configured, so it won't get proper formatting
    logger.warning("aiolocust requires a freethreading Python build")


original_sigint_handler = signal.getsignal(signal.SIGINT)
original_sigterm_handler = signal.getsignal(signal.SIGTERM)


def desired_user_count_stage_index_reset_stats(
    stages: list[Stage], elapsed: float, current_stage_index: int
) -> tuple[int | None, int, bool]:
    total_time: float = 0.0
    previous_user_count: int = 0
    reset_stats = False
    for i in range(len(stages)):
        stage = stages[i]
        total_time += stage.duration
        if i > current_stage_index:
            reset_stats = reset_stats or stages[i - 1].reset_stats  # have we passed a stage that asked for a reset?
        if elapsed <= total_time:
            time_left_in_stage = total_time - elapsed
            if stage.target is not None:
                return (
                    math.ceil(
                        previous_user_count
                        + (stage.target - previous_user_count) * (1 - time_left_in_stage / stage.duration)
                    ),
                    i,
                    reset_stats,
                )
            else:
                return (previous_user_count, i, reset_stats)
        if stage.target is not None:
            previous_user_count = stage.target

    return None, -1, False


def shutdown_timeout() -> None:
    logger.warning("Shutdown timed out")
    os._exit(124)  # GNU timeout EXIT_TIMEDOUT code


class LoopWorker(threading.Thread):
    def __init__(self) -> None:
        super().__init__(daemon=True)
        self.loop = new_event_loop()

    def run(self) -> None:
        asyncio.set_event_loop(self.loop)
        self.loop.run_forever()
        self.loop.close()

    async def _cancel_pending_tasks(self) -> None:
        # Cancel any background tasks (e.g. rate limiter) before stopping the loop.
        # Without this, we would get something like:
        # Exception ignored while calling asyncio function ... ImportError: sys.meta_path is None, Python is likely shutting down
        pending_tasks = [task for task in asyncio.all_tasks() if task is not asyncio.current_task() and not task.done()]
        for task in pending_tasks:
            task.cancel()
        if pending_tasks:
            await asyncio.gather(*pending_tasks, return_exceptions=True)

    def stop(self) -> None:
        if self.loop.is_closed():
            return

        try:
            fut = asyncio.run_coroutine_threadsafe(self._cancel_pending_tasks(), self.loop)
            fut.result(timeout=2)
        except RuntimeError, FutureTimeoutError:
            logger.info("Failed to fully drain worker loop tasks before stop", exc_info=True)

        self.loop.call_soon_threadsafe(self.loop.stop)
        self.join(timeout=2)


class Runner:
    def __init__(
        self,
        users: list[type[User]],
        user_count: int = 1,
        duration: int | None = None,
        rate: float | None = None,
        iterations: int | None = None,
        reset_stats: bool = False,
        host: str | None = None,
        config: dict[str, Any] | None = None,
        event_loops: int | None = None,
        html_report: Path | None = None,
        json_report: Path | None = None,
    ) -> None:
        signal.signal(signal.SIGINT, self.signal_handler)
        signal.signal(signal.SIGTERM, self.signal_handler)
        self.running = False
        self._shutdown_lock = threading.Lock()
        self._shutdown_started = False
        self._shutdown_waiters: set[asyncio.Future[None]] = set()
        self.start_time = 0.0
        configure_telemetry()
        self.sf: stats.StatsFormatter
        self.console = Console()
        self.users = users
        self.next_user_index = 0
        self.host = host
        self.iteration_counter = SafeCounter(iterations)
        self.exit_code: int | None = None
        self.requests: list[stats.StatsRowData]
        config = config or {}

        self.forced_shutdown_timer = threading.Timer(config.get("shutdown_timeout", 30), shutdown_timeout)
        self.stats_print_interval = config.get("stats_print_interval", 2)
        if "stages" in config:
            self.stages = [Stage(**item) for item in config["stages"]]
            if user_count > 1 or duration or rate:
                logger.info("Both stages and user_count/duration/rate were specified, stages will take precedence")
            logger.debug(f"Stages: {self.stages}")
        else:
            ramp_up_time = user_count / rate if rate else 0
            if duration:
                if ramp_up_time >= duration:
                    self.stages = [Stage(duration, user_count, False)]
                else:
                    self.stages = [
                        Stage(ramp_up_time, user_count, reset_stats),
                        Stage(duration - ramp_up_time, user_count, False),
                    ]
            else:
                self.stages = [
                    Stage(ramp_up_time, user_count, reset_stats),
                    Stage(99999999, user_count, False),
                ]
            logger.debug(f"Stages: {self.stages}")

        self.target_user_count = max((stage.target for stage in self.stages if stage.target is not None), default=0)
        logger.info(f"Starting test (target user count: {self.target_user_count})")

        if event_loops is None:
            if cpu_count := os.cpu_count():
                # for heavy calculations this may need to be increased,
                # but for I/O bound tasks 1/2 of CPU cores seems to be very efficient
                self.event_loops = max(cpu_count // 2, 1)
            else:
                self.event_loops = 1
        else:
            self.event_loops = event_loops
        self.html_report = html_report
        self.json_report = json_report
        self.running_users: set[User] = set()
        self.futures: list[asyncio.Future] = []
        self.user_futures: dict[Any, asyncio.Future] = {}
        self.user_stop_futures: dict[User, Future[None]] = {}

    async def stats_printer(self) -> None:
        first = True
        while self.running:
            if not first:
                rows = self.sf.collect_stats_rows(time.time())
                self.console.print(self.sf.get_table(rows))
            first = False
            await asyncio.sleep(self.stats_print_interval)

    async def shutdown(self, reason=None) -> None:
        with self._shutdown_lock:
            if not self.running or self._shutdown_started:
                logger.debug("Already shutting down, ignoring shutdown() call")
                return
            self._shutdown_started = True

        logger.info(f"Shutting down ({reason or 'no reason given'})")
        await events.shutdown_requested.fire(self)
        self.forced_shutdown_timer.start()

        with self._shutdown_lock:
            self.running = False

        for user in list(self.running_users):
            user.running = False

        self._notify_shutdown_waiters()

    def _notify_shutdown_waiters(self) -> None:
        with self._shutdown_lock:
            waiters = tuple(self._shutdown_waiters)

        def notify(waiter: asyncio.Future[None]) -> None:
            if not waiter.done():
                waiter.set_result(None)

        for waiter in waiters:
            waiter.get_loop().call_soon_threadsafe(notify, waiter)

    async def wait_for_user_stop(self, user: User) -> None:
        stop_future = self.user_stop_futures.get(user)
        if stop_future is not None:
            await asyncio.wrap_future(stop_future)

    async def wait_for_shutdown(self) -> None:
        waiter = asyncio.get_running_loop().create_future()
        with self._shutdown_lock:
            if not self.running:
                return
            self._shutdown_waiters.add(waiter)

        try:
            await waiter
        finally:
            with self._shutdown_lock:
                self._shutdown_waiters.discard(waiter)

    def finalize_shutdown(self) -> None:
        for fut in self.futures:
            _ = fut.result()

        metrics.get_meter_provider().shutdown()  # pyright: ignore[reportAttributeAccessIssue]
        _logs.get_logger_provider().shutdown()  # pyright: ignore[reportAttributeAccessIssue]

        # # wake up event loops
        # for w in self.workers:
        #     w.loop.call_soon_threadsafe(lambda: None)
        for fut in self.futures:
            _ = fut.result()
        logger.debug("Shutdown complete. Total iteration count: %d", self.iteration_counter.value)
        # flush otel

        # metrics.get_meter_provider().force_flush(timeout_millis=1000)  # pyright: ignore[reportAttributeAccessIssue]
        # logger.debug("Meter provider shut down")
        # _logs.get_logger_provider().force_flush(timeout_millis=1000)  # pyright: ignore[reportAttributeAccessIssue]
        # print("Logger provider shut down")
        # trace.get_tracer_provider().shutdown()  # pyright: ignore[reportAttributeAccessIssue]
        # logger.debug("Tracer provider shut down")
        self.forced_shutdown_timer.cancel()

    async def user_loop(self, user_instance: User) -> None:
        try:
            async with user_instance.cm():
                while user_instance.running and self.running:
                    if self.iteration_counter.increment():
                        user_instance.running = False
                        self.running_users.remove(user_instance)
                        if not self.running_users:
                            await self.shutdown(f"reached iteration limit ({self.iteration_counter.value})")
                        self._notify_shutdown_waiters()
                        break
                    try:
                        await user_instance.run()
                    except EXPECTED_ERRORS:
                        pass  # these errors should already have been recorded by the User
        except Exception as e:
            if isinstance(e, RuntimeError) and "cannot schedule new futures after interpreter shutdown" in str(e):
                return
            record_error(str(e))
            logger.exception(e)
            user_instance.running = False
            self.running_users.discard(user_instance)
            if not self.running_users:
                self.exit_code = 1
                await self.shutdown("all users stopped after an error")
        finally:
            self.user_stop_futures.pop(user_instance, None)

    def signal_handler(self, signal: int, _frame) -> None:
        if not self.running:
            # probably repeat signal, just exit immediately
            os._exit(128 + signal)  # this is linux standard, apparently
        print()

        loop = asyncio.get_running_loop()

        def schedule_shutdown():
            asyncio.create_task(self.shutdown("got SIGINT/CTRL-C"))

        loop.call_soon_threadsafe(schedule_shutdown)

    def run_test(self) -> None:
        asyncio.run(self.run_test_async(), loop_factory=new_event_loop)

    def add_user(self, worker: LoopWorker) -> None:
        user_class = self.users[self.next_user_index % len(self.users)]
        self.next_user_index += 1
        user = user_class(self)
        self.running_users.add(user)
        self.user_stop_futures[user] = Future()
        fut = asyncio.run_coroutine_threadsafe(self.user_loop(user), worker.loop)
        self.futures.append(fut)  # type: ignore
        self.user_futures[user] = fut  # type: ignore

    def stop_user(self) -> None:
        if not self.running_users:
            return
        user = self.running_users.pop()
        user.running = False
        stop_future = self.user_stop_futures.get(user)
        if stop_future and not stop_future.done():
            stop_future.set_result(None)
        # Prune completed or cancelled futures from the tracking list
        fut = self.user_futures.pop(user, None)
        if fut:
            self.futures[:] = [f for f in self.futures if f is not fut]

    async def run_test_async(self) -> None:
        self.running = True
        await events.startup.fire(self)
        self.workers = [LoopWorker() for _ in range(self.event_loops)]
        for w in self.workers:
            w.start()
        logger.debug(f"Running with {self.event_loops} event loops")
        await asyncio.sleep(0.1)

        loop = asyncio.get_running_loop()
        stats_printer_task = loop.create_task(self.stats_printer())

        self.start_time = time.time()
        self.sf = stats.StatsFormatter(self.start_time)
        self.current_user_count = 0
        current_users_gauge.set(self.current_user_count)
        stage_index = 0
        while self.running:
            await asyncio.sleep(0.01)
            elapsed = time.time() - self.start_time
            new_user_count, stage_index, reset_stats = desired_user_count_stage_index_reset_stats(
                self.stages, elapsed, stage_index
            )
            if new_user_count is None:
                await self.shutdown(f"target duration elapsed after {elapsed:.1f}s")
                break
            if reset_stats:
                logger.info("Resetting stats")
                self.sf = stats.StatsFormatter(time.time())

            change = new_user_count - self.current_user_count
            if change > 0:
                for i in range(change):
                    worker = self.workers[(i + self.current_user_count) % self.event_loops]
                    self.add_user(worker)
            elif change < 0:
                for i in range(-change):
                    self.stop_user()
            self.current_user_count = new_user_count
            current_users_gauge.set(self.current_user_count)

        if self.running:  # if we exited the loop without a signal, we should still do a proper shutdown
            await self.shutdown("run_test loop exited - possibly due to an exception?")
        end_time = time.time()
        stats_printer_task.cancel()

        rows = self.sf.collect_stats_rows(end_time)
        summary_table = self.sf.get_table(rows, True)
        self.request_stats: list[stats.StatsRowData] = rows[:-1]
        self.total_stats: stats.StatsRowData = rows[-1]
        self.console.print(summary_table)
        error_table = self.sf.get_error_table() if errortracker.error_counter else None

        if errortracker.error_counter:
            self.console.print(error_table)

        if self.json_report:
            logger.debug(f"Saving JSON report to {self.json_report}")

            entries: dict[str, Any] = {
                "start_time": self.start_time,
                "end_time": end_time,
                "elapsed": end_time - self.start_time,
                "total": None,  # this is just here for ordering purposes
                "requests": [],
            }

            for request in self.request_stats:
                entries["requests"].append(request.asdict())

            entries["total"] = self.total_stats.asdict()

            self.json_report.parent.mkdir(parents=True, exist_ok=True)
            with open(self.json_report, "w", encoding="utf-8") as write_file:
                json.dump(entries, write_file, indent=2)
                write_file.write("\n")

        if self.html_report:
            logger.debug(f"Saving HTML report to {self.html_report}")
            report_console = Console(record=True, file=io.StringIO())

            summary_table.title = f"{datetime.fromtimestamp(self.start_time).strftime('%Y-%m-%d %H:%M:%S.%f')[:-4]} - {datetime.fromtimestamp(end_time).strftime('%H:%M:%S.%f')[:-4]} ({end_time - self.start_time:.4f}s, target user count: {self.target_user_count})"
            report_console.print(summary_table)
            if error_table:
                report_console.print(error_table)
            self.html_report.parent.mkdir(parents=True, exist_ok=True)
            report_console.save_html(str(self.html_report), inline_styles=True)

        self.finalize_shutdown()
        for w in self.workers:
            w.stop()

        await events.shutdown_completed.fire(self)
