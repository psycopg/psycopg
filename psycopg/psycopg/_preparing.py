"""
Support for prepared statements
"""

# Copyright (C) 2020 The Psycopg Team

from __future__ import annotations

import re
from enum import IntEnum, auto
from typing import TYPE_CHECKING, Any, TypeAlias
from collections import OrderedDict, deque
from collections.abc import Sequence

from . import pq
from .abc import PQGen
from ._queries import PostgresQuery
from ._capabilities import capabilities

if TYPE_CHECKING:
    from .pq.abc import PGconn, PGresult
    from ._connection_base import BaseConnection

Key: TypeAlias = tuple[bytes, tuple[int, ...]]

COMMAND_OK = pq.ExecStatus.COMMAND_OK
TUPLES_OK = pq.ExecStatus.TUPLES_OK
PIPELINE_ABORTED = pq.ExecStatus.PIPELINE_ABORTED

_HAS_SEND_CLOSE = capabilities.has_send_close_prepared()


class Prepare(IntEnum):
    NO = auto()
    YES = auto()
    SHOULD = auto()


class PrepareManager:
    # Threshold requesting the default suitable for the server: see `get_threshold()`.
    DEFAULT_THRESHOLD = -1

    # Number of times a query is executed before it is prepared.
    prepare_threshold: int | None = 5

    # Maximum number of prepared statements on the connection.
    prepared_max: int = 100

    def __init__(self) -> None:
        # Map (query, types) to the number of times the query was seen.
        self._counts: OrderedDict[Key, int] = OrderedDict()

        # Map (query, types) to the name of the statement if  prepared.
        self._names: OrderedDict[Key, bytes] = OrderedDict()

        # Counter to generate prepared statements names
        self._prepared_idx = 0

        # Names of the statements to deallocate. `None` to deallocate them all
        # (only used if the libpq can't close them at protocol level).
        self._to_flush = deque[bytes | None]()

    @classmethod
    def get_threshold(cls, threshold: int | None, pgconn: PGconn) -> int | None:
        """
        Return the `prepare_threshold` to use for the threshold requested.

        If it is `DEFAULT_THRESHOLD`, return the default for the server
        connected: `!None` if the connection goes through a PgBouncer which
        doesn't support prepared statements, because they would fail. PgBouncer
        reports its configuration from version 1.26.

        Raise `!ValueError` for the other negative numbers.
        """
        if threshold != cls.DEFAULT_THRESHOLD:
            if threshold is not None and threshold < 0:
                raise ValueError(f"prepare_threshold can't be negative: {threshold}")
            return threshold

        # In session mode the prepared statements work anyway.
        status = pgconn.parameter_status
        if status(b"pgbouncer.max_prepared_statements") == b"0" and (
            status(b"pgbouncer.pool_mode") in (b"transaction", b"statement")
        ):
            return None

        return cls.prepare_threshold

    @staticmethod
    def key(query: PostgresQuery) -> Key:
        return (query.query, query.types)

    def get(
        self, query: PostgresQuery, prepare: bool | None = None
    ) -> tuple[Prepare, bytes]:
        """
        Check if a query is prepared, and return whether to prepare it.
        """
        if prepare is False or self.prepare_threshold is None:
            # The user doesn't want this query to be prepared
            return Prepare.NO, b""

        if name := self._names.get(key := self.key(query)):
            # The query was already prepared in this session
            return Prepare.YES, name

        count = self._counts.get(key, 0)
        if count >= self.prepare_threshold or prepare:
            # The query has been executed enough times and needs to be prepared
            name = f"_pg3_{self._prepared_idx}".encode()
            self._prepared_idx += 1
            return Prepare.SHOULD, name
        else:
            # The query is not to be prepared yet
            return Prepare.NO, b""

    def _should_discard(
        self,
        prep: Prepare,
        results: Sequence[PGresult],
        __should_clear: Any = re.compile(
            rb"^(?:DROP|ALTER|ROLLBACK|DISCARD ALL|DEALLOCATE ALL)\b"
        ).match,
    ) -> bool:
        """Check if we need to discard our entire state: it should happen on
        rollback or on dropping objects, because the same object may get
        recreated and postgres would fail internal lookups.
        """
        if self._names or prep == Prepare.SHOULD:
            for result in results:
                if result.status != COMMAND_OK:
                    continue
                if (cmdstat := result.command_status) and __should_clear(cmdstat):
                    return self.clear()
        return False

    @staticmethod
    def _check_results(results: Sequence[PGresult]) -> bool:
        """Return False if 'results' are invalid for the prepared statement cache."""
        if len(results) != 1:
            # We cannot prepare a multiple statement
            return False

        if COMMAND_OK != results[0].status != TUPLES_OK:
            # We don't prepare failed queries or other weird results
            return False

        return True

    def _rotate(self) -> None:
        """Evict an old value from the cache.

        If it was prepared, deallocate it. Do it only once: if the cache was
        resized, deallocate gradually.
        """
        if len(self._counts) > self.prepared_max:
            self._counts.popitem(last=False)

        if len(self._names) > self.prepared_max:
            name = self._names.popitem(last=False)[1]
            self._to_flush.append(name)

    def maybe_add_to_cache(
        self, query: PostgresQuery, prep: Prepare, name: bytes
    ) -> Key | None:
        """Handle 'query' for possible addition to the cache.

        If a new entry has been added, or if a counted query has been moved to
        the prepared ones, return its key, so that the caller can validate the
        query results. Return None otherwise (meaning that the query state in
        the cache didn't change, or that the cache is not enabled).
        """
        # don't do anything if prepared statements are disabled
        if self.prepare_threshold is None:
            return None

        if (key := self.key(query)) in self._counts:
            if prep is Prepare.SHOULD:
                del self._counts[key]
                self._names[key] = name
                # The query is prepared now: return the key, so that the
                # results of the query are validated and the statement is
                # removed from the cache if it wasn't prepared on the server
                # (e.g. because the pipeline was aborted before the Parse).
                return key
            else:
                self._counts[key] += 1
                self._counts.move_to_end(key)
            return None

        elif key in self._names:
            self._names.move_to_end(key)
            return None

        else:
            if prep is Prepare.SHOULD:
                self._names[key] = name
            else:
                self._counts[key] = 1
            return key

    def validate(
        self, key: Key | None, prep: Prepare, name: bytes, results: Sequence[PGresult]
    ) -> None:
        """Validate the state of the cache by checking query 'results'.

        'key' is the entry added by the query, as returned by
        `maybe_add_to_cache()`. It must be called for every query, even when
        no entry was added, because any query may discard the statements
        prepared on the server.

        Possibly record a command to perform maintenance on the database side.
        """
        if self._should_discard(prep, results):
            return

        if key is None:
            return

        if not self._check_results(results):
            self._names.pop(key, None)
            self._counts.pop(key, None)
            # If the statement was prepared, deallocate it, because we are
            # not tracking it anymore.
            #
            # In an aborted pipeline the statement was not prepared. We must
            # not deallocate it with libpq < 17, where we use a DEALLOCATE
            # query, which fails if the statement doesn't exist. The check is
            # not needed with PQsendClosePrepared(), which doesn't fail, so it
            # can be dropped once libpq 17 is the minimum version supported.
            if prep is Prepare.SHOULD and not any(
                res.status == PIPELINE_ABORTED for res in results
            ):
                self._to_flush.append(name)
        else:
            self._rotate()

    def clear(self) -> bool:
        """Clear the cache of the maintenance commands.

        Clear the internal state and prepare a command to clear the state of
        the server.
        """
        self._counts.clear()
        if self._names:
            if _HAS_SEND_CLOSE:
                self._to_flush.extend(self._names.values())
            else:
                self._to_flush.clear()
                self._to_flush.append(None)
            self._names.clear()
            return True
        else:
            return False

    def maintain_gen(self, conn: BaseConnection[Any]) -> PQGen[None]:
        """
        Generator to send the commands to perform periodic maintenance

        Deallocate unneeded commands in the server, or flush the prepared
        statements server state entirely if necessary.
        """
        if not self._to_flush:
            return

        if _HAS_SEND_CLOSE:
            names = [name for name in self._to_flush if name is not None]
            self._to_flush.clear()
            yield from conn._close_prepared(names)
        else:
            while self._to_flush:
                yield from conn._deallocate(self._to_flush.popleft())
