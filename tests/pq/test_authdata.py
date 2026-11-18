from __future__ import annotations

from select import select
from typing import Any

import pytest

import psycopg
from psycopg import pq

from ..fix_oauth import FakeOAuthServer

pytestmark = [
    pytest.mark.libpq(">= 18"),
    pytest.mark.skipif(
        pq.__impl__ != "python" and pq.__build_version__ < 180000,
        reason="the libpq used to build psycopg doesn't support OAuth",
    ),
]


def test_no_hook(oauth_server: FakeOAuthServer) -> None:
    # Without a hook the libpq uses its builtin flow, if available, which
    # fails to reach the issuer.
    with pytest.raises(psycopg.OperationalError) as ex:
        psycopg.connect(oauth_server.conninfo)
    msg = str(ex.value)
    assert "OpenID discovery" in msg or "no OAuth flows are available" in msg
    assert oauth_server.attempts == 1
    assert not oauth_server.tokens


def test_no_hook_blocking(oauth_server: FakeOAuthServer) -> None:
    # The blocking connect() lets the other threads run (the fake server too).
    pgconn = pq.PGconn.connect(oauth_server.conninfo.encode())
    assert pgconn.status == pq.ConnStatus.BAD
    msg = pgconn.get_error_message()
    assert "OpenID discovery" in msg or "no OAuth flows are available" in msg
    assert oauth_server.attempts == 1
    pgconn.finish()


def test_authdata_values() -> None:
    assert pq.AuthData.PROMPT_OAUTH_DEVICE.value == 0
    assert pq.AuthData.OAUTH_BEARER_TOKEN.value == 1
    assert pq.AuthData.OAUTH_BEARER_TOKEN_V2.value == 2


def test_request_classes() -> None:
    assert issubclass(pq.PromptOAuthDevice, pq.AuthDataRequest)
    assert issubclass(pq.OAuthBearerRequest, pq.AuthDataRequest)
    assert issubclass(pq.OAuthBearerRequestV2, pq.OAuthBearerRequest)
    assert pq.PromptOAuthDevice.auth_data_type == pq.AuthData.PROMPT_OAUTH_DEVICE
    assert pq.OAuthBearerRequest.auth_data_type == pq.AuthData.OAUTH_BEARER_TOKEN
    assert pq.OAuthBearerRequestV2.auth_data_type == pq.AuthData.OAUTH_BEARER_TOKEN_V2
    for cls in (pq.AuthDataRequest, pq.PromptOAuthDevice, pq.OAuthBearerRequest):
        assert cls.__module__ == "psycopg.pq"


def test_set_get(auth_data_hook: None) -> None:
    assert pq.get_auth_data_hook() is None

    def hook(request: pq.AuthDataRequest, pgconn: pq.abc.PGconn) -> bool:
        return False

    pq.set_auth_data_hook(hook)
    assert pq.get_auth_data_hook() is hook
    pq.set_auth_data_hook(None)
    assert pq.get_auth_data_hook() is None


def test_token(oauth_server: FakeOAuthServer, auth_data_hook: None) -> None:
    def hook(request: pq.AuthDataRequest, pgconn: pq.abc.PGconn) -> bool:
        assert isinstance(request, pq.OAuthBearerRequest)
        request.token = "my-token"
        return True

    pq.set_auth_data_hook(hook)
    with psycopg.connect(oauth_server.conninfo) as conn:
        assert conn.info.status == psycopg.pq.ConnStatus.OK
    assert oauth_server.tokens == ["my-token"]


def test_request(oauth_server: FakeOAuthServer, auth_data_hook: None) -> None:
    requests = []

    def hook(request: pq.AuthDataRequest, pgconn: pq.abc.PGconn) -> bool:
        requests.append(request)
        assert isinstance(request, pq.OAuthBearerRequest)
        request.token = "my-token"
        return True

    pq.set_auth_data_hook(hook)
    psycopg.connect(oauth_server.conninfo).close()

    (request,) = requests
    if pq.version() >= 190000:
        assert type(request) is pq.OAuthBearerRequestV2
        assert request.auth_data_type == pq.AuthData.OAUTH_BEARER_TOKEN_V2
        assert request.issuer == oauth_server.issuer
        assert request.error is None
    else:
        assert type(request) is pq.OAuthBearerRequest
        assert request.auth_data_type == pq.AuthData.OAUTH_BEARER_TOKEN
    assert request.openid_configuration == oauth_server.discovery_uri
    assert request.scope == oauth_server.scope
    assert request.altsock is None


def test_no_scope(oauth_server: FakeOAuthServer, auth_data_hook: None) -> None:
    oauth_server.scope = None
    scopes = []

    def hook(request: pq.AuthDataRequest, pgconn: pq.abc.PGconn) -> bool:
        assert isinstance(request, pq.OAuthBearerRequest)
        scopes.append(request.scope)
        request.token = "my-token"
        return True

    pq.set_auth_data_hook(hook)
    psycopg.connect(oauth_server.conninfo).close()
    assert scopes in ([None], [""])


def test_pgconn(oauth_server: FakeOAuthServer, auth_data_hook: None) -> None:
    got: dict[str, Any] = {}

    def hook(request: pq.AuthDataRequest, pgconn: pq.abc.PGconn) -> bool:
        assert isinstance(request, pq.OAuthBearerRequest)
        got["pgconn"] = pgconn
        got["host"] = pgconn.host
        got["port"] = pgconn.port
        got["db"] = pgconn.db
        got["user"] = pgconn.user
        got["info"] = {opt.keyword: opt.val for opt in pgconn.info}
        got["status"] = pgconn.status
        request.token = "my-token"
        return True

    pq.set_auth_data_hook(hook)
    with psycopg.connect(oauth_server.conninfo) as conn:
        assert got["pgconn"] is conn.pgconn

    assert got["host"] == b"127.0.0.1"
    assert got["port"] == str(oauth_server.port).encode()
    assert got["db"] == b"oauthdb"
    assert got["user"] == b"oauthuser"
    assert got["info"][b"oauth_client_id"] == b"psycopg-test"
    assert got["status"] not in (pq.ConnStatus.OK, pq.ConnStatus.BAD)


def test_connect_start(oauth_server: FakeOAuthServer, auth_data_hook: None) -> None:
    # The hook works with a PGconn used directly.
    pgconns = []

    def hook(request: pq.AuthDataRequest, pgconn: pq.abc.PGconn) -> bool:
        assert isinstance(request, pq.OAuthBearerRequest)
        pgconns.append(pgconn)
        request.token = "my-token"
        return True

    pq.set_auth_data_hook(hook)
    pgconn = pq.PGconn.connect_start(oauth_server.conninfo.encode())
    wait_connect(pgconn)
    assert pgconn.status == pq.ConnStatus.OK
    assert pgconns == [pgconn]
    assert oauth_server.tokens == ["my-token"]
    pgconn.finish()


@pytest.mark.libpq(">= 19")
def test_v2_declined(oauth_server: FakeOAuthServer, auth_data_hook: None) -> None:
    # Declining the V2 request, the libpq makes the V1 one.
    types = []

    def hook(request: pq.AuthDataRequest, pgconn: pq.abc.PGconn) -> bool:
        types.append(type(request))
        if isinstance(request, pq.OAuthBearerRequestV2):
            request.token = "not-sent"
            return False
        assert isinstance(request, pq.OAuthBearerRequest)
        request.token = "v1-token"
        return True

    pq.set_auth_data_hook(hook)
    psycopg.connect(oauth_server.conninfo).close()
    assert types == [pq.OAuthBearerRequestV2, pq.OAuthBearerRequest]
    assert oauth_server.tokens == ["v1-token"]


def test_declined(oauth_server: FakeOAuthServer, prev_c_hook: list[int]) -> None:
    # The requests not handled go to the hook installed before.
    received = []

    def hook(request: pq.AuthDataRequest, pgconn: pq.abc.PGconn) -> bool:
        received.append(request.auth_data_type)
        # Leave no trace on the request passed to the libpq.
        if isinstance(request, pq.OAuthBearerRequest):
            request.token = "not-sent"
        return False

    pq.set_auth_data_hook(hook)
    with pytest.raises(psycopg.OperationalError):
        psycopg.connect(oauth_server.conninfo)

    assert received
    assert prev_c_hook[: len(received)] == received
    assert not oauth_server.tokens


def test_no_hook_prev(oauth_server: FakeOAuthServer, prev_c_hook: list[int]) -> None:
    # Without a hook the requests go to the hook installed before.
    with pytest.raises(psycopg.OperationalError):
        psycopg.connect(oauth_server.conninfo)
    if pq.version() >= 190000:
        assert prev_c_hook[:2] == [
            pq.AuthData.OAUTH_BEARER_TOKEN_V2,
            pq.AuthData.OAUTH_BEARER_TOKEN,
        ]
    else:
        assert prev_c_hook[:1] == [pq.AuthData.OAUTH_BEARER_TOKEN]


def test_set_hook_reuses_trampoline(
    oauth_server: FakeOAuthServer, prev_c_hook: list[int]
) -> None:
    # Setting a hook more than once doesn't install the trampoline as its own
    # previous hook (which would recurse forever).
    def hook(request: pq.AuthDataRequest, pgconn: pq.abc.PGconn) -> bool:
        return False

    pq.set_auth_data_hook(hook)
    pq.set_auth_data_hook(hook)
    pq.set_auth_data_hook(None)
    pq.set_auth_data_hook(hook)
    with pytest.raises(psycopg.OperationalError):
        psycopg.connect(oauth_server.conninfo)
    assert prev_c_hook


@pytest.mark.libpq("< 18")
def test_not_supported() -> None:
    with pytest.raises(psycopg.NotSupportedError):
        pq.set_auth_data_hook(lambda request, pgconn: False)


def wait_connect(pgconn: pq.abc.PGconn) -> None:
    while True:
        if (rv := pgconn.connect_poll()) == pq.PollingStatus.OK:
            return
        elif rv == pq.PollingStatus.READING:
            select([pgconn.socket], [], [], 10)
        elif rv == pq.PollingStatus.WRITING:
            select([], [pgconn.socket], [], 10)
        else:
            raise AssertionError(f"connection failed: {pgconn.get_error_message()}")
