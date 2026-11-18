"""
Objects to implement the libpq authentication data hooks.

The objects are shared by all the libpq wrapper implementations, which pass
the requests to the hook and copy the data set by the hook to the libpq.
"""

# Copyright (C) 2026 The Psycopg Team

from __future__ import annotations

import threading
from typing import TYPE_CHECKING, TypeAlias
from collections.abc import Callable

from ._enums import AuthData, PollingStatus

if TYPE_CHECKING:
    from .abc import PGconn

AuthDataHook: TypeAlias = Callable[["AuthDataRequest", "PGconn"], bool]
"""The signature of an authentication data hook."""

OAuthPoll: TypeAlias = Callable[["PGconn"], PollingStatus]
OAuthCleanup: TypeAlias = Callable[["PGconn"], None]


class AuthDataRequest:
    """
    The base class of the requests passed to an authentication data hook.
    """

    __module__ = "psycopg.pq"

    auth_data_type: AuthData
    """The type of data requested, as the libpq identifies it."""


class PromptOAuthDevice(AuthDataRequest):
    """
    The request to show a device authorization prompt to the user.

    It is made by the device authorization flow implemented by the libpq,
    when the user must visit a web page to authorize the connection. The
    hook should show the information to the user and return `!True`,
    without waiting. If the hook doesn't return `!True` the libpq prints a
    message on stderr. See :ref:`oauth-device-prompt`.

    The request is synchronous only: unlike `OAuthBearerRequest` it has no
    `!set_async()`, so the hook must not block, if the connection is async.
    """

    __module__ = "psycopg.pq"

    auth_data_type = AuthData.PROMPT_OAUTH_DEVICE

    verification_uri: str
    """The address the user must visit."""

    user_code: str
    """The code the user must enter in the page."""

    verification_uri_complete: str | None
    """
    An address including the code, if the provider offers one: suitable for a
    link, or a QR code.
    """

    expires_in: int
    """The number of seconds the user has to complete the authorization."""

    def __init__(
        self,
        verification_uri: str,
        user_code: str,
        verification_uri_complete: str | None,
        expires_in: int,
    ):
        self.verification_uri = verification_uri
        self.user_code = user_code
        self.verification_uri_complete = verification_uri_complete
        self.expires_in = expires_in

    def __repr__(self) -> str:
        return (
            f"<{self.__class__.__qualname__} {self.verification_uri!r}"
            f" {self.user_code!r} at 0x{id(self):x}>"
        )


class OAuthBearerRequest(AuthDataRequest):
    """
    The request for an OAuth bearer token.

    The hook either sets the `token` and returns `!True`, or, if the token
    can't be obtained without blocking, calls `set_async()` and returns
    `!True`. See :ref:`oauth-hook` and :ref:`oauth-async`.
    """

    __module__ = "psycopg.pq"

    auth_data_type = AuthData.OAUTH_BEARER_TOKEN

    openid_configuration: str | None
    """The URL of the OAuth discovery document of the provider."""

    scope: str | None
    """The space-separated scopes required by the server, if known."""

    token: str | None
    """The bearer token to send to the server, to be set by the hook."""

    altsock: int | None
    """
    The file descriptor of the socket to wait for, when `!poll()` returns
    `!READING` or `!WRITING`. The connection is waited on this socket instead
    of on its own one.
    """

    def __init__(self, openid_configuration: str | None, scope: str | None):
        self.openid_configuration = openid_configuration
        self.scope = scope
        self.token = None
        self.altsock = None
        self._poll: OAuthPoll | None = None
        self._cleanup: OAuthCleanup | None = None

    def __repr__(self) -> str:
        return (
            f"<{self.__class__.__qualname__} {self.openid_configuration!r}"
            f" at 0x{id(self):x}>"
        )

    def set_async(self, poll: OAuthPoll, cleanup: OAuthCleanup) -> None:
        """
        Declare that the token will be available later.

        :param poll: A function called by the libpq to check if the token is
            available. It must not block.
        :param cleanup: A function called when the libpq doesn't need the
            request anymore, whether a token was provided or not.

        Both functions receive the connection being authenticated.

        After the hook returns `!True`, the libpq calls `!poll()`, which
        must return:

        - `~PollingStatus.OK`, after setting the `token`;
        - `~PollingStatus.READING` or `~PollingStatus.WRITING`, after setting
          `altsock` to a socket: `!poll()` will be called again when the
          socket is readable, or writable;
        - `~PollingStatus.FAILED` if the token can't be obtained. Raising an
          exception has the same effect.

        `!cleanup()` might be called while the connection is being closed, or
        finalized.
        """
        self._poll = poll
        self._cleanup = cleanup


class OAuthBearerRequestV2(OAuthBearerRequest):
    """
    The request for an OAuth bearer token made by the libpq 19 and newer: an
    `OAuthBearerRequest` with the following additions.
    """

    __module__ = "psycopg.pq"

    auth_data_type = AuthData.OAUTH_BEARER_TOKEN_V2

    issuer: str
    """
    The identifier of the provider, as in the ``oauth_issuer`` connection
    parameter.
    """

    error: str | None
    """
    A message describing why a token couldn't be obtained, which the hook may
    set before failing, raising an exception. The libpq includes it in the
    message of the exception raised on the failed connection.
    """

    def __init__(
        self, openid_configuration: str | None, scope: str | None, issuer: str
    ):
        super().__init__(openid_configuration, scope)
        self.issuer = issuer
        self.error = None


# The hook set by the user. The implementations read it when the libpq calls
# their trampoline.
_hook: AuthDataHook | None = None


def _no_trampoline() -> None:
    raise ImportError("no libpq wrapper implementation imported")


# Install the trampoline of the libpq wrapper implementation in the libpq.
# Replaced by `psycopg.pq.import_from_libpq()`.
_install_trampoline: Callable[[], None] = _no_trampoline

_lock = threading.Lock()


def set_auth_data_hook(hook: AuthDataHook | None) -> None:
    """
    Set the authentication data hook, called for every connection in the
    process.

    :param hook: The function to call, or `!None` to remove the current hook.

    The function replaces the hook previously set: use `get_auth_data_hook()`
    before setting yours, and call the previous hook for the requests you
    don't handle, if you want to play well with other libraries. See
    :ref:`oauth-global-hook`.

    Raise `~psycopg.NotSupportedError` if the libpq version is less than 18.
    """
    global _hook
    with _lock:
        # Raise NotSupportedError if the libpq doesn't have the hooks.
        _install_trampoline()
        _hook = hook


def get_auth_data_hook() -> AuthDataHook | None:
    """
    Return the authentication data hook, `!None` if none is set.

    Only the hook set by `set_auth_data_hook()` is returned, not the libpq
    default one.
    """
    return _hook
