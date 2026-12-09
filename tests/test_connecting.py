from __future__ import annotations

import pytest

import psycopg
import psycopg.waiting
from psycopg import errors as e
from psycopg import pq
from psycopg.errors import FinishedPGconn

try:
    from psycopg import _connecting
except ImportError:
    # Allow importing the test module in pool integration tests with older
    # Psycopg versions
    pass


@pytest.fixture
def pgconn(dsn):
    pgconn = pq.PGconn.connect_start(dsn.encode())
    yield pgconn
    pgconn.finish()


def test_not_connecting(pgconn):
    assert psycopg.connecting_class(pgconn) is None


def test_connecting(pgconn):
    with _connecting.connecting(pgconn, psycopg.AsyncConnection):
        assert psycopg.connecting_class(pgconn) is psycopg.AsyncConnection
    assert psycopg.connecting_class(pgconn) is None
    assert not _connecting._connecting


def test_connecting_error(pgconn):
    with pytest.raises(ZeroDivisionError):
        with _connecting.connecting(pgconn, psycopg.Connection):
            1 / 0
    assert psycopg.connecting_class(pgconn) is None
    assert not _connecting._connecting


def test_connecting_debug(pgconn):
    # The hook receives the real PGconn, not the debug wrapper.
    from psycopg.pq._debug import PGconnDebug

    with _connecting.connecting(PGconnDebug(pgconn), psycopg.Connection):
        assert psycopg.connecting_class(pgconn) is psycopg.Connection
    assert psycopg.connecting_class(pgconn) is None


def test_address_reused(pgconn):
    # An attempt unregistering late doesn't remove the entry of a new
    # connection with the same address.
    late = _connecting.connecting(pgconn, psycopg.Connection)
    late.__enter__()
    with _connecting.connecting(pgconn, psycopg.AsyncConnection):
        late.__exit__(None, None, None)
        assert psycopg.connecting_class(pgconn) is psycopg.AsyncConnection
    assert psycopg.connecting_class(pgconn) is None


def test_connecting_finished(pgconn):
    pgconn.finish()
    with _connecting.connecting(pgconn, psycopg.Connection):
        assert not _connecting._connecting


def test_finished(pgconn):
    pgconn.finish()
    assert psycopg.connecting_class(pgconn) is None
    assert psycopg.connecting_class(FinishedPGconn()) is None


def test_connect_unregisters(dsn, conn_cls):
    with conn_cls.connect(dsn) as conn:
        assert psycopg.connecting_class(conn.pgconn) is None
    assert not _connecting._connecting


def test_connect_failed_unregisters(dsn):
    with pytest.raises(psycopg.OperationalError):
        psycopg.Connection.connect(dsn, user="nosuchuser_connecting")
    assert not _connecting._connecting


def test_wait_failed_unregisters(dsn, monkeypatch):
    # The entry is removed also if waiting for the connection fails.
    registered = []

    def wait_connect(pgconn, **kwargs):
        registered.append(psycopg.connecting_class(pgconn))
        raise e._WaitTimeout("wait timeout expired")

    monkeypatch.setattr(psycopg.waiting, "wait_connect", wait_connect)
    with pytest.raises(psycopg.errors.ConnectionTimeout):
        psycopg.Connection.connect(dsn)
    assert registered == [psycopg.Connection]
    assert not _connecting._connecting
