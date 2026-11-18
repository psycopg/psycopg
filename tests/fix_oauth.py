"""
A fake PostgreSQL server requesting OAUTHBEARER authentication.

It speaks just enough of the protocol to let the libpq go through the OAuth
discovery and to send a bearer token, without OAuth infrastructure.
"""

from __future__ import annotations

import sys
import json
import ctypes
import socket
import struct
import logging
import threading
from typing import Any
from dataclasses import dataclass, field
from collections.abc import Callable, Iterator

import pytest

logger = logging.getLogger("psycopg.test.oauth")

SSL_REQUEST = 80877103
GSSENC_REQUEST = 80877104
CANCEL_REQUEST = 80877102

# The issuer must be https for the libpq to accept it. Nothing is fetched
# from it when a hook provides the token; the libpq builtin flow, used when
# no hook does, gets a connection refused at once.
ISSUER = "https://127.0.0.1:1/oauth"


@dataclass
class FakeOAuthServer:
    """A server accepting the connections authenticated with a bearer token."""

    issuer: str = ISSUER
    scope: str | None = "openid postgres"

    # Decide if a token is accepted: by default every token is.
    check_token: Callable[[str], bool] = lambda token: True

    # The tokens received, in order.
    tokens: list[str] = field(default_factory=list)

    # Number of connections received with a startup message.
    attempts: int = 0

    host: str = "127.0.0.1"
    port: int = 0

    _sock: socket.socket | None = None
    _threads: list[threading.Thread] = field(default_factory=list)
    _closing: bool = False

    @property
    def discovery_uri(self) -> str:
        return f"{self.issuer}/.well-known/openid-configuration"

    @property
    def conninfo(self) -> str:
        return (
            f"host={self.host} port={self.port} dbname=oauthdb user=oauthuser"
            f" oauth_issuer={self.issuer} oauth_client_id=psycopg-test"
            " sslmode=disable gssencmode=disable connect_timeout=10"
        )

    def start(self) -> None:
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind((self.host, 0))
        self.port = self._sock.getsockname()[1]
        self._sock.listen(16)
        t = threading.Thread(target=self._accept_loop, daemon=True)
        t.start()
        self._threads.append(t)

    def stop(self) -> None:
        self._closing = True
        if self._sock:
            try:
                # Wake up accept()
                socket.create_connection((self.host, self.port), timeout=1).close()
            except OSError:
                pass
            self._sock.close()
        for t in self._threads:
            t.join(timeout=5)

    def _accept_loop(self) -> None:
        assert self._sock
        while True:
            try:
                conn, _ = self._sock.accept()
            except OSError:
                return
            if self._closing:
                conn.close()
                return
            t = threading.Thread(target=self._serve, args=(conn,), daemon=True)
            t.start()
            self._threads.append(t)

    def _serve(self, conn: socket.socket) -> None:
        with conn:
            conn.settimeout(30)
            try:
                self._handle(conn)
            except (OSError, EOFError) as ex:
                logger.debug("fake server connection closed: %s", ex)

    def _handle(self, conn: socket.socket) -> None:
        # Startup phase: refuse encryption, read the startup message.
        body = b""
        while True:
            (size,) = struct.unpack("!i", _recv(conn, 4))
            body = _recv(conn, size - 4)
            (code,) = struct.unpack("!i", body[:4])
            if code in (SSL_REQUEST, GSSENC_REQUEST):
                conn.sendall(b"N")
                continue
            elif code == CANCEL_REQUEST:
                return
            break

        self.attempts += 1
        minor = code & 0xFFFF
        params = body[4:].split(b"\0")
        pq_opts = [p for p in params[::2] if p.startswith(b"_pq_.")]
        if minor != 0 or pq_opts:
            # Ask to fall back to protocol 3.0, without protocol options.
            msg = struct.pack("!ii", 0, len(pq_opts))
            msg += b"".join(o + b"\0" for o in pq_opts)
            _send(conn, b"v", msg)

        # AuthenticationSASL
        _send(conn, b"R", struct.pack("!i", 10) + b"OAUTHBEARER\0\0")

        mtype, body = _recv_msg(conn)
        assert mtype == b"p", mtype
        mech, rest = body.split(b"\0", 1)
        assert mech == b"OAUTHBEARER", mech
        (dsize,) = struct.unpack("!i", rest[:4])
        data = rest[4 : 4 + dsize]
        auth = _parse_auth(data)

        if not auth:
            # Discovery: tell the client where the provider is.
            doc = {
                "status": "invalid_token",
                "openid-configuration": self.discovery_uri,
            }
            if self.scope is not None:
                doc["scope"] = self.scope
            _send(conn, b"R", struct.pack("!i", 11) + json.dumps(doc).encode())
            mtype, body = _recv_msg(conn)
            assert (mtype, body) == (b"p", b"\x01"), (mtype, body)
            _send_error(conn, "28000", "OAuth bearer authentication failed")
            return

        scheme, _, token = auth.partition(" ")
        assert scheme.lower() == "bearer", auth
        self.tokens.append(token)
        if not self.check_token(token):
            _send_error(conn, "28000", "OAuth bearer authentication failed")
            return

        # AuthenticationOk and the rest of a successful startup.
        _send(conn, b"R", struct.pack("!i", 0))
        for k, v in [
            ("server_version", "18.0"),
            ("server_encoding", "UTF8"),
            ("client_encoding", "UTF8"),
            ("DateStyle", "ISO, MDY"),
            ("integer_datetimes", "on"),
            ("standard_conforming_strings", "on"),
            ("TimeZone", "UTC"),
        ]:
            _send(conn, b"S", f"{k}\0{v}\0".encode())
        _send(conn, b"K", struct.pack("!ii", 4242, 123456))
        _send(conn, b"Z", b"I")

        # Wait for the client to terminate.
        while True:
            mtype, body = _recv_msg(conn)
            if mtype == b"X":
                return
            _send_error(conn, "0A000", "the fake server doesn't run queries")
            _send(conn, b"Z", b"I")


def _parse_auth(data: bytes) -> str:
    """Return the value of the auth key of an OAUTHBEARER initial response."""
    # gs2 header, then key=value pairs separated by \x01
    _, _, kvpairs = data.partition(b"\x01")
    for kv in kvpairs.split(b"\x01"):
        if kv.startswith(b"auth="):
            return kv[5:].decode()
    return ""


def _recv(conn: socket.socket, n: int) -> bytes:
    buf = b""
    while len(buf) < n:
        if not (chunk := conn.recv(n - len(buf))):
            raise EOFError("connection closed by the client")
        buf += chunk
    return buf


def _recv_msg(conn: socket.socket) -> tuple[bytes, bytes]:
    mtype = _recv(conn, 1)
    (size,) = struct.unpack("!i", _recv(conn, 4))
    return mtype, _recv(conn, size - 4)


def _send(conn: socket.socket, mtype: bytes, body: bytes) -> None:
    conn.sendall(mtype + struct.pack("!i", len(body) + 4) + body)


def _send_error(conn: socket.socket, sqlstate: str, message: str) -> None:
    fields = [("S", "FATAL"), ("V", "FATAL"), ("C", sqlstate), ("M", message)]
    body = b"".join(f"{k}{v}\0".encode() for k, v in fields) + b"\0"
    _send(conn, b"E", body)


@pytest.fixture
def oauth_server() -> Iterator[FakeOAuthServer]:
    """A fake server requesting OAuth authentication: connect to its conninfo."""
    server = FakeOAuthServer()
    server.start()
    try:
        yield server
    finally:
        server.stop()


def live_auth_requests() -> int:
    """The number of requests held by the libpq, waiting for their cleanup."""
    from psycopg import pq

    return sys.modules[pq.PGconn.__module__]._live_auth_requests()  # type: ignore


@pytest.fixture
def auth_data_hook() -> Iterator[None]:
    """Remove the authentication data hook at the end of the test."""
    from psycopg import pq

    yield
    pq.set_auth_data_hook(None)
    assert live_auth_requests() == 0


@pytest.fixture
def prev_c_hook(libpq: Any, auth_data_hook: None) -> Iterator[list[int]]:
    """Install a C hook before Psycopg's one, recording the requests received.

    The hook returns 0 (not handled), so the libpq continues with its flow.
    """
    from psycopg import pq

    hook_type = ctypes.CFUNCTYPE(
        ctypes.c_int, ctypes.c_int, ctypes.c_void_p, ctypes.c_void_p
    )
    libpq.PQsetAuthDataHook.argtypes = [ctypes.c_void_p]
    libpq.PQsetAuthDataHook.restype = None
    libpq.PQdefaultAuthDataHook.restype = ctypes.c_int

    received: list[int] = []

    @hook_type  # type: ignore[untyped-decorator]
    def c_hook(type_: int, conn: int, data: int) -> int:
        received.append(type_)
        return 0

    # Install our hook in place of the trampoline: setting a Psycopg hook
    # finds it and calls it for the requests not handled.
    libpq.PQsetAuthDataHook(ctypes.cast(c_hook, ctypes.c_void_p))
    pq.set_auth_data_hook(None)
    try:
        yield received
    finally:
        # Replace our hook with the default one, before it's deallocated.
        default = ctypes.cast(libpq.PQdefaultAuthDataHook, ctypes.c_void_p)
        libpq.PQsetAuthDataHook(default)
        pq.set_auth_data_hook(None)
