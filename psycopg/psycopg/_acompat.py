"""
Utilities to ease the differences between async and sync code.

These objects offer a similar interface between sync and async versions; the
script async_to_sync.py will replace the async names with the sync names
when generating the sync version.
"""

# Copyright (C) 2023 The Psycopg Team

from __future__ import annotations

import queue
import asyncio
import threading
from typing import Any, TypeAlias
from collections.abc import Callable, Coroutine

from ._compat import TypeVar

Worker: TypeAlias = threading.Thread
AWorker: TypeAlias = asyncio.Task[None]
Lock = threading.Lock
ALock = asyncio.Lock


def _reentrant_error() -> Exception:
    """The error raised on re-entering the connection lock from its owner."""
    # Imported here to avoid a circular import at module load time.
    from .errors import ProgrammingError

    return ProgrammingError("another command is already in progress")


class ConnLock:
    """The connection lock, refusing to be entered twice by the same thread.

    The lock is held while a generator handed to the caller is alive, such as
    `Cursor.stream()`, `Cursor.copy()` and `Connection.notifies()`. Entering
    it again from the same thread would wait on a lock it already owns, so
    raise the error the connection documentation promises instead.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._owner: int | None = None

    def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
        if timeout is not None and timeout >= 0:
            acquired = self._lock.acquire(blocking, timeout)
        else:
            acquired = self._lock.acquire(blocking)
        if acquired:
            self._owner = threading.get_ident()
        return acquired

    def release(self) -> None:
        self._owner = None
        self._lock.release()

    def locked(self) -> bool:
        return self._lock.locked()

    def __enter__(self) -> bool:
        if self._owner == threading.get_ident():
            raise _reentrant_error()
        return self.acquire()

    def __exit__(self, *args: Any) -> None:
        self.release()


class AConnLock:
    """The async connection lock, refusing to be entered twice by the same task."""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._owner: asyncio.Task[None] | None = None

    async def acquire(self) -> bool:
        await self._lock.acquire()
        self._owner = asyncio.current_task()
        return True

    def release(self) -> None:
        self._owner = None
        self._lock.release()

    def locked(self) -> bool:
        return self._lock.locked()

    async def __aenter__(self) -> bool:
        if self._owner is not None and self._owner is asyncio.current_task():
            raise _reentrant_error()
        return await self.acquire()

    async def __aexit__(self, *args: Any) -> None:
        self.release()


T = TypeVar("T")


class Queue(queue.Queue[T]):
    """
    A Queue subclass with an interruptible get() method.
    """

    def get(self, block: bool = True, timeout: float | None = None) -> T:
        # Always specify a timeout to make the wait interruptible.
        if timeout is None:
            timeout = 24.0 * 60.0 * 60.0
        return super().get(block=block, timeout=timeout)


class AQueue(asyncio.Queue[T]):
    pass


def aspawn(
    f: Callable[..., Coroutine[Any, Any, None]],
    args: tuple[Any, ...] = (),
    name: str | None = None,
) -> asyncio.Task[None]:
    """
    Equivalent to asyncio.create_task.
    """
    return asyncio.create_task(f(*args), name=name)


def spawn(
    f: Callable[..., Any],
    args: tuple[Any, ...] = (),
    name: str | None = None,
) -> threading.Thread:
    """
    Equivalent to creating and running a daemon thread.
    """
    t = threading.Thread(target=f, args=args, name=name, daemon=True)
    t.start()
    return t


async def agather(*tasks: asyncio.Task[Any], timeout: float | None = None) -> None:
    """
    Equivalent to asyncio.gather or Thread.join()
    """
    wait = asyncio.gather(*tasks)
    try:
        if timeout is not None:
            await asyncio.wait_for(asyncio.shield(wait), timeout=timeout)
        else:
            await wait
    except TimeoutError:
        pass
    else:
        return


def gather(*tasks: threading.Thread, timeout: float | None = None) -> None:
    """
    Equivalent to asyncio.gather or Thread.join()
    """
    for t in tasks:
        if not t.is_alive():
            continue
        t.join(timeout)
