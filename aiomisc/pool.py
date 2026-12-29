import asyncio
import logging
from abc import ABC, abstractmethod
from collections import defaultdict
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from random import random
from typing import Any, Generic, NoReturn, Self, TypeVar

from .compat import EventLoopMixin
from .utils import cancel_tasks

T = TypeVar("T", bound=Any)
Number = int | float

log = logging.getLogger(__name__)


class ContextManager(AbstractAsyncContextManager):
    __slots__ = "__aenter", "__aexit", "__instance"

    sentinel = object()

    def __init__(
        self,
        aenter: Callable[..., Awaitable[T]],
        aexit: Callable[..., Awaitable[T]],
    ):
        self.__aenter = aenter
        self.__aexit = aexit
        self.__instance = self.sentinel

    async def __aenter__(self) -> T:
        if self.__instance is not self.sentinel:
            raise RuntimeError("Reuse of context manager is not acceptable")

        self.__instance = await self.__aenter()
        return self.__instance

    async def __aexit__(
        self, exc_type: Any, exc_value: Any, traceback: Any
    ) -> Any:
        await self.__aexit(self.__instance)


class PoolBase(ABC, EventLoopMixin, Generic[T]):
    __slots__ = (
        "_closed",
        "_close_lock",
        "_create_slots",
        "_drained",
        "_instances",
        "_lazy_growth",
        "_recycle",
        "_recycle_bin",
        "_recycle_times",
        "_semaphore",
        "_tasks",
        "_len",
        "_maxsize",
        "_used",
    ) + EventLoopMixin.__slots__

    _tasks: set[Any]
    _used: dict[T, asyncio.Task[Any] | None]
    _instances: asyncio.Queue
    _recycle_bin: asyncio.Queue

    def __init__(
        self,
        maxsize: int = 10,
        recycle: int | None = None,
        *,
        lazy_growth: bool = False,
    ):
        assert recycle is None or recycle > 0, (
            "recycle should be positive number or None"
        )

        self._maxsize = maxsize
        self._closed = False
        self._drained = asyncio.Event()
        self._close_lock = asyncio.Lock()
        self._instances = asyncio.Queue()
        self._recycle_bin = asyncio.Queue()

        # Wait for a checkout, not just a returned instance: a failed
        # creation or check also frees capacity for the next borrower.
        self._semaphore = asyncio.Semaphore(maxsize)
        self._create_slots = maxsize
        self._lazy_growth = lazy_growth
        self._len = 0

        self._recycle = recycle

        self._tasks = set()
        self._used = {}

        self._recycle_times: defaultdict[float, Any] = defaultdict(
            self.loop.time
        )

        self.__start_recycler()

    def __start_recycler(self) -> None:
        task = self.loop.create_task(self.__recycler())
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def __destroy(self, instance: T) -> None:
        try:
            await self._destroy_instance(instance)
        except asyncio.CancelledError:
            task = asyncio.current_task()
            if task is not None and task.cancelling():
                # A later close() can retry interrupted destruction.
                self._recycle_bin.put_nowait(instance)
                raise
            log.exception("Destruction cancelled for instance %r", instance)
        except Exception:
            log.exception("Error destroying instance %r", instance)

    async def __recycler(self) -> NoReturn:
        worker = asyncio.current_task()
        assert worker is not None
        while True:
            # A destroy hook may have handled the cancellation itself.
            if worker.cancelling():
                raise asyncio.CancelledError
            instance = await self._recycle_bin.get()
            try:
                await self.__destroy(instance)
            finally:
                self._recycle_bin.task_done()

    @abstractmethod
    async def _create_instance(self) -> T:
        pass

    @abstractmethod
    async def _destroy_instance(self, instance: Any) -> None:
        pass

    # noinspection PyMethodMayBeStatic,PyUnusedLocal
    @abstractmethod
    async def _check_instance(self, instance: Any) -> bool:
        return True

    def __len__(self) -> int:
        return self._len

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        await self.close()

    def __recycle_instance(self, instance: Any) -> None:
        self._len -= 1
        self._create_slots += 1
        self._semaphore.release()
        if instance in self._recycle_times:
            self._recycle_times.pop(instance)

        self._recycle_bin.put_nowait(instance)

    async def __create_new_instance(self) -> None:
        self._create_slots -= 1
        try:
            instance: Any = await self._create_instance()
        except BaseException:
            self._create_slots += 1
            self._semaphore.release()
            raise
        if self._closed:
            await self.__destroy(instance)
            raise RuntimeError("Pool is closed")

        self._len += 1

        if self._recycle:
            deadline = self._recycle * (1 + random())
            self._recycle_times[instance] += deadline

        await self._instances.put(instance)

    async def __acquire(self) -> T:
        while not self._closed:
            await self._semaphore.acquire()
            if self._closed:
                # Pass the shutdown wakeup on to the next waiter.
                self._semaphore.release()
                break

            if self._create_slots and (
                not self._lazy_growth or self._instances.empty()
            ):
                await self.__create_new_instance()

            instance = self._instances.get_nowait()
            valid = False
            try:
                valid = await self._check_instance(instance)
            except Exception:
                log.exception("Check instance %r failed", instance)
                raise
            finally:
                if self._closed:
                    # The pool could not see this instance during the check.
                    await self.__destroy(instance)
                elif not valid:
                    self.__recycle_instance(instance)

            if valid and not self._closed:
                self._used[instance] = asyncio.current_task()
                return instance

        raise RuntimeError("Pool is closed")

    async def __release(self, instance: Any) -> None:
        if instance not in self._used:
            return
        del self._used[instance]
        if self._closed:
            self._len -= 1
            self._recycle_bin.put_nowait(instance)
            if not self._used:
                self._drained.set()
            return

        if self._recycle and self._recycle_times[instance] < self.loop.time():
            self.__recycle_instance(instance)
            return

        self._instances.put_nowait(instance)
        self._semaphore.release()

    def acquire(self) -> AbstractAsyncContextManager[T]:
        return ContextManager(self.__acquire, self.__release)

    async def close(
        self, timeout: Number | None = None, *, grace_period: Number | None = 0
    ) -> None:
        """Stop checkouts, optionally wait for returns, then destroy instances.

        :param timeout: Seconds allowed for cleanup after the grace period.
        :param grace_period: Seconds to wait for borrowers. Zero closes
            immediately and None waits indefinitely.
        """
        if grace_period is not None and grace_period < 0:
            raise ValueError("grace_period must be non-negative")
        if grace_period != 0 and asyncio.current_task() in self._used.values():
            raise RuntimeError(
                "Cannot wait for a resource borrowed by this task"
            )

        if not self._closed:
            self._closed = True
            self._semaphore.release()

        try:
            if grace_period != 0 and self._used:
                async with asyncio.timeout(grace_period):
                    await self._drained.wait()
        except TimeoutError:
            pass
        finally:
            await self.__finish_close(timeout)

    async def __finish_close(self, timeout: Number | None) -> None:
        async with asyncio.timeout(timeout), self._close_lock:
            for instance in self._used:
                self._recycle_bin.put_nowait(instance)
            self._used.clear()
            self._drained.set()
            while not self._instances.empty():
                self._recycle_bin.put_nowait(self._instances.get_nowait())

            self._len = 0
            self._recycle_times.clear()

            # Drain both idle resources and pending recycling in parallel.
            for _ in range(min(self._maxsize, self._recycle_bin.qsize())):
                self.__start_recycler()

            try:
                await self._recycle_bin.join()
            finally:
                await cancel_tasks(self._tasks)
