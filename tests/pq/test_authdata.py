from __future__ import annotations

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
