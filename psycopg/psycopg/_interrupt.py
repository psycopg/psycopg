"""
Exceptions interrupting a running query.
"""

# Copyright (C) 2026 The Psycopg Team

from __future__ import annotations

from asyncio import CancelledError
from collections.abc import Iterable

# The exceptions which, if raised while waiting for a query, cause the query
# to be cancelled. Global state, like the signal handlers likely to raise them.
exceptions: tuple[type[BaseException], ...] = (
    CancelledError,
    KeyboardInterrupt,
    SystemExit,
)


def get_interrupt_exceptions() -> tuple[type[BaseException], ...]:
    """
    Return the exceptions cancelling a running query.
    """
    return exceptions


def set_interrupt_exceptions(excs: Iterable[type[BaseException]]) -> None:
    """
    Set the exceptions cancelling a running query.
    """
    global exceptions

    excs = tuple(excs)
    for exc in excs:
        if not (isinstance(exc, type) and issubclass(exc, BaseException)):
            raise TypeError(f"exception class expected, got {exc!r}")

    exceptions = excs
