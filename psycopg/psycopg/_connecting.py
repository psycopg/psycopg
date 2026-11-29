"""
Tracking of the connections being established by the connection classes.
"""

# Copyright (C) 2026 The Psycopg Team

from __future__ import annotations

import threading
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .pq.abc import PGconn

# The class whose connect() is making a connection, by the address of its
# libpq PGconn, for the duration of the connection attempt. The address,
# rather than the object, is the key because a hook receives the real PGconn
# even when the connection uses a wrapper (PSYCOPG_DEBUG).
#
# The value is a list, a new object at every registration: when unregistering
# an entry is only removed if it is the same object, so that a connection
# attempt that has already finished its PGconn can't remove the entry of a new
# connection which got the same address in another thread.
_connecting: dict[int, list[Any]] = {}
_connecting_lock = threading.Lock()


def connecting_class(pgconn: PGconn) -> type[Any] | None:
    """
    Return the class whose `!connect()` method is making a connection.

    :param pgconn: The connection being established.
    :type pgconn: `pq.PGconn`

    Return `!None` if `!pgconn` is not being established by a Psycopg
    connection class, for instance if it was created by
    `pq.PGconn.connect_start()` directly, or if it has already finished
    connecting.

    An :ref:`authentication data hook <oauth>` can use it to know if it is
    serving a sync or an async connection.
    """
    if (ptr := pgconn.pgconn_ptr) is None:
        return None
    with _connecting_lock:
        entry = _connecting.get(ptr)
    return entry[0] if entry is not None else None


def _register(pgconn: PGconn, cls: type | None) -> list[Any] | None:
    """Record `!cls` as making `!pgconn`; return the token to unregister it."""
    if cls is None or (ptr := pgconn.pgconn_ptr) is None:
        return None
    token = [cls, ptr]
    with _connecting_lock:
        _connecting[ptr] = token
    return token


def _unregister(token: list[Any] | None) -> None:
    """Remove the entry added by `_register()`, if still there."""
    if token is None:
        return
    with _connecting_lock:
        if _connecting.get(ptr := token[1]) is token:
            del _connecting[ptr]
