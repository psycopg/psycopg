from __future__ import annotations

import socket

import pytest

import psycopg
from psycopg import pq

from .fix_oauth import FakeOAuthServer, live_auth_requests

if True:  # ASYNC
    import asyncio

pytestmark = [
    pytest.mark.anyio,
    pytest.mark.libpq(">= 18"),
    pytest.mark.skipif(
        pq.__impl__ != "python" and pq.__build_version__ < 180000,
        reason="the libpq used to build psycopg doesn't support OAuth",
    ),
]


def token_hook(classes: list[type | None]) -> pq.abc.AuthDataHook:
    def hook(request: pq.AuthDataRequest, pgconn: pq.abc.PGconn) -> bool:
        assert isinstance(request, pq.OAuthBearerRequest)
        classes.append(psycopg.connecting_class(pgconn))
        request.token = "my-token"
        return True

    return hook


async def test_connect(oauth_server: FakeOAuthServer, auth_data_hook: None) -> None:
    classes: list[type | None] = []
    pq.set_auth_data_hook(token_hook(classes))
    async with await psycopg.AsyncConnection.connect(oauth_server.conninfo) as aconn:
        assert psycopg.connecting_class(aconn.pgconn) is None
    assert classes == [psycopg.AsyncConnection]
    assert oauth_server.tokens == ["my-token"]


async def test_connect_subclass(
    oauth_server: FakeOAuthServer, auth_data_hook: None
) -> None:
    class MyConnection(psycopg.AsyncConnection):
        pass

    classes: list[type | None] = []
    pq.set_auth_data_hook(token_hook(classes))
    async with await MyConnection.connect(oauth_server.conninfo) as aconn:
        assert isinstance(aconn, MyConnection)
    assert classes == [MyConnection]


async def test_connect_failed(
    oauth_server: FakeOAuthServer, auth_data_hook: None
) -> None:
    classes: list[type | None] = []

    def hook(request: pq.AuthDataRequest, pgconn: pq.abc.PGconn) -> bool:
        classes.append(psycopg.connecting_class(pgconn))
        raise LookupError("no token")

    pq.set_auth_data_hook(hook)
    with pytest.raises(psycopg.OperationalError) as ex:
        await psycopg.AsyncConnection.connect(oauth_server.conninfo)
    assert classes == [psycopg.AsyncConnection]
    assert ex.value.pgconn
    assert psycopg.connecting_class(ex.value.pgconn) is None


async def test_async_flow(oauth_server: FakeOAuthServer, auth_data_hook: None) -> None:
    # A hook obtaining the token without blocking, if the connection is async.
    rsock, wsock = socket.socketpair()
    rsock.setblocking(False)
    cleanups: list[pq.abc.PGconn] = []

    def hook(request: pq.AuthDataRequest, pgconn: pq.abc.PGconn) -> bool:
        assert isinstance(request, pq.OAuthBearerRequest)
        cls = psycopg.connecting_class(pgconn)
        assert cls
        if issubclass(cls, psycopg.Connection):
            # Blocking is fine.
            request.token = "sync-token"
            return True

        # Obtain the token in the background and tell the libpq when done.
        if True:  # ASYNC
            asyncio.get_running_loop().call_later(0.05, wsock.send, b"x")

        def poll(pgconn: pq.abc.PGconn) -> pq.PollingStatus:
            try:
                rsock.recv(1)
            except BlockingIOError:
                request.altsock = rsock.fileno()
                return pq.PollingStatus.READING
            request.token = "async-token"
            return pq.PollingStatus.OK

        request.set_async(poll, cleanups.append)
        return True

    pq.set_auth_data_hook(hook)
    try:
        async with await psycopg.AsyncConnection.connect(
            oauth_server.conninfo
        ) as aconn:
            pgconn = aconn.pgconn
    finally:
        rsock.close()
        wsock.close()

    if True:  # ASYNC
        assert oauth_server.tokens == ["async-token"]
        assert cleanups == [pgconn]
    else:
        assert oauth_server.tokens == ["sync-token"]
        assert not cleanups
    assert pgconn.status == pq.ConnStatus.BAD  # closed
    assert live_auth_requests() == 0


@pytest.mark.slow
async def test_connect_timeout(auth_data_hook: None) -> None:
    # A timeout abandoning the connection calls the cleanup.
    server = FakeOAuthServer()
    server.start()
    rsock, wsock = socket.socketpair()
    cleanups: list[pq.abc.PGconn] = []

    def hook(request: pq.AuthDataRequest, pgconn: pq.abc.PGconn) -> bool:
        assert isinstance(request, pq.OAuthBearerRequest)

        def poll(pgconn: pq.abc.PGconn) -> pq.PollingStatus:
            # The token never arrives.
            request.altsock = rsock.fileno()
            return pq.PollingStatus.READING

        request.set_async(poll, cleanups.append)
        return True

    pq.set_auth_data_hook(hook)
    try:
        with pytest.raises(psycopg.errors.ConnectionTimeout):
            await psycopg.AsyncConnection.connect(server.conninfo, connect_timeout=1)
    finally:
        server.stop()
        rsock.close()
        wsock.close()

    assert len(cleanups) == 1
    assert live_auth_requests() == 0


async def test_pool(oauth_server: FakeOAuthServer, auth_data_hook: None) -> None:
    psycopg_pool = pytest.importorskip("psycopg_pool")

    classes: list[type | None] = []
    pq.set_auth_data_hook(token_hook(classes))
    async with psycopg_pool.AsyncConnectionPool(
        oauth_server.conninfo, min_size=2, open=False
    ) as pool:
        await pool.open(wait=True)
        async with pool.connection() as aconn:
            assert psycopg.connecting_class(aconn.pgconn) is None
    assert classes == [psycopg.AsyncConnection] * 2
    assert oauth_server.tokens == ["my-token"] * 2
