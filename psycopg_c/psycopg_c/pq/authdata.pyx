"""
psycopg_c.pq authentication data hooks implementation.
"""

# Copyright (C) 2026 The Psycopg Team

from cpython.ref cimport Py_DECREF, Py_INCREF
from libc.stdlib cimport free
from libc.string cimport strdup

import os
import threading
from weakref import ref

from psycopg.pq import _auth
from psycopg.pq._enums import PollingStatus


# The PGconn objects by address of their libpq structure: the libpq callbacks
# only receive the pointer. Filled when the object is created, emptied before
# PQfinish(): after that the address may be reused.
cdef dict _pgconns = {}

# The PGconn objects being finished, while PQfinish() runs: the cleanup of an
# OAuth request may need them. Only used if there are requests alive.
cdef dict _closing = {}

# The number of requests the libpq holds, with a reference in their `user`.
cdef Py_ssize_t _live_requests = 0

# The hook found installed in the libpq when we installed ours.
cdef libpq.PQauthDataHook_type _prev_hook = NULL

# The blocking connect() running in the thread, if any, as [PGconn]: the
# object is created by the auth data hook if called, before PQconnectdb()
# returns the pointer.
_blocking = threading.local()


cdef void _register_pgconn(PGconn pgconn):
    _pgconns[<size_t>pgconn._pgconn_ptr] = ref(pgconn)


cdef void _finish_pgconn(PGconn pgconn, libpq.PGconn *pgconn_ptr, bint dying):
    """Call PQfinish() on a pointer already detached from its object.

    If *dying* the object is being deallocated and can't be referenced.
    """
    cdef size_t key = <size_t>pgconn_ptr
    if _pgconns is not None:
        _pgconns.pop(key, None)

    if dying or not _live_requests or _closing is None:
        libpq.PQfinish(pgconn_ptr)
        return

    # PQfinish() may call the cleanup of an OAuth request.
    _closing[key] = pgconn
    try:
        libpq.PQfinish(pgconn_ptr)
    finally:
        _closing.pop(key, None)


cdef object _lookup_pgconn(libpq.PGconn *pgconn_ptr):
    if pgconn_ptr is NULL:
        return None
    cdef size_t key = <size_t>pgconn_ptr
    wr = _pgconns.get(key)
    if wr is not None:
        if (pgconn := wr()) is not None:
            return pgconn
    if (pgconn := _closing.get(key)) is not None:
        return pgconn

    # A connection made by a blocking connect(): create the object it will
    # return.
    pending = getattr(_blocking, "pending", None)
    if pending and pending[0] is None:
        pending[0] = pgconn = PGconn._from_ptr(pgconn_ptr)
        return pgconn

    return None


def _install_auth_data_hook() -> None:
    """Install the trampoline in the libpq, if not installed yet.

    Called by `psycopg.pq.set_auth_data_hook()`, with the hooks lock held.
    """
    global _prev_hook

    _check_supported("PQsetAuthDataHook", 180000)
    if libpq.PQlibVersion() < 180000:
        raise e.NotSupportedError(
            "PQsetAuthDataHook requires libpq from PostgreSQL 18 on the client;"
            f" version {version_pretty(libpq.PQlibVersion())} available instead"
        )

    cdef libpq.PQauthDataHook_type current = libpq.PQgetAuthDataHook()
    if current == <libpq.PQauthDataHook_type>_auth_data_hook:
        return

    _prev_hook = current
    libpq.PQsetAuthDataHook(<libpq.PQauthDataHook_type>_auth_data_hook)


cdef int _call_prev_hook(
    libpq.PGauthData type_, libpq.PGconn *pgconn_ptr, void *data
) noexcept:
    cdef int rv
    with nogil:
        if _prev_hook is not NULL:
            rv = _prev_hook(type_, pgconn_ptr, data)
        else:
            rv = libpq.PQdefaultAuthDataHook(type_, pgconn_ptr, data)
    return rv


cdef int _auth_data_hook(
    libpq.PGauthData type_, libpq.PGconn *pgconn_ptr, void *data
) noexcept nogil:
    with gil:
        return _auth_data_hook_gil(type_, pgconn_ptr, data)


cdef int _auth_data_hook_gil(
    libpq.PGauthData type_, libpq.PGconn *pgconn_ptr, void *data
) noexcept:
    hook = _auth._hook
    if hook is None:
        return _call_prev_hook(type_, pgconn_ptr, data)
    if (pgconn := _lookup_pgconn(pgconn_ptr)) is None:
        return _call_prev_hook(type_, pgconn_ptr, data)

    try:
        if type_ == libpq.PQAUTHDATA_PROMPT_OAUTH_DEVICE:
            request = _make_prompt_oauth_device(<libpq.PGpromptOAuthDevice *>data)
        elif type_ == libpq.PQAUTHDATA_OAUTH_BEARER_TOKEN:
            request = _make_oauth_bearer_request(
                <libpq.PGoauthBearerRequest *>data, False
            )
        elif type_ == libpq.PQAUTHDATA_OAUTH_BEARER_TOKEN_V2:
            request = _make_oauth_bearer_request(
                <libpq.PGoauthBearerRequest *>data, True
            )
        else:
            return _call_prev_hook(type_, pgconn_ptr, data)
    except BaseException:
        return -1

    try:
        handled = hook(request, pgconn)
    except BaseException:
        # Swallow any exception: an escaped one would let the libpq go on
        # with its own flow.
        try:
            _write_error(request, <libpq.PGoauthBearerRequest *>data)
        except BaseException:
            pass
        return -1

    try:
        if not handled:
            return _call_prev_hook(type_, pgconn_ptr, data)

        if isinstance(request, _auth.OAuthBearerRequest):
            _commit_oauth_bearer_request(request, <libpq.PGoauthBearerRequest *>data)
    except BaseException:
        return -1

    return 1


cdef object _make_prompt_oauth_device(libpq.PGpromptOAuthDevice *prompt):
    uri_complete = prompt.verification_uri_complete
    return _auth.PromptOAuthDevice(
        verification_uri=prompt.verification_uri.decode(),
        user_code=prompt.user_code.decode(),
        verification_uri_complete=(
            uri_complete.decode() if uri_complete is not NULL else None
        ),
        expires_in=prompt.expires_in,
    )


cdef object _make_oauth_bearer_request(libpq.PGoauthBearerRequest *breq, bint v2):
    config = (
        breq.openid_configuration.decode()
        if breq.openid_configuration is not NULL else None
    )
    scope = breq.scope.decode() if breq.scope is not NULL else None
    if not v2:
        return _auth.OAuthBearerRequest(config, scope)

    cdef libpq.PGoauthBearerRequestV2 *breq2 = <libpq.PGoauthBearerRequestV2 *>breq
    issuer = breq2.issuer.decode() if breq2.issuer is not NULL else ""
    return _auth.OAuthBearerRequestV2(config, scope, issuer)


cdef int _commit_oauth_bearer_request(
    object request, libpq.PGoauthBearerRequest *breq
) except -1:
    """Copy into the libpq structure what the hook set on the request."""
    cdef char *token = NULL
    if request.token is not None:
        token = _strdup(request.token.encode())

    _keep_until_cleanup(request, breq)
    if token is not NULL:
        breq.token = token
    if request._poll is not None:
        breq.async_ = _oauth_async
    return 0


cdef int _write_error(object request, libpq.PGoauthBearerRequest *breq) except -1:
    """Pass the error set on a V2 request to the libpq, if any."""
    if not isinstance(request, _auth.OAuthBearerRequestV2) or request.error is None:
        return 0

    cdef libpq.PGoauthBearerRequestV2 *breq2 = <libpq.PGoauthBearerRequestV2 *>breq
    cdef char *error = _strdup(request.error.encode(errors="replace"))
    if breq.user is NULL:
        _keep_until_cleanup(request, breq)
    free(<void *>breq2.error)
    breq2.error = error
    return 0


cdef char *_strdup(bytes b) except NULL:
    cdef char *rv = strdup(b)
    if rv is NULL:
        raise MemoryError("couldn't allocate a string for the libpq")
    return rv


cdef void _keep_until_cleanup(object request, libpq.PGoauthBearerRequest *breq):
    global _live_requests
    Py_INCREF(request)
    breq.user = <void *>request
    breq.cleanup = _oauth_cleanup
    _live_requests += 1


cdef libpq.PostgresPollingStatusType _oauth_async(
    libpq.PGconn *pgconn_ptr,
    libpq.PGoauthBearerRequest *breq,
    libpq.pq_socktype *altsock,
) noexcept nogil:
    cdef int rv
    with gil:
        rv = _oauth_async_gil(pgconn_ptr, breq, altsock)
    return <libpq.PostgresPollingStatusType>rv


cdef int _oauth_async_gil(
    libpq.PGconn *pgconn_ptr,
    libpq.PGoauthBearerRequest *breq,
    libpq.pq_socktype *altsock,
) noexcept:
    if breq.user is NULL:
        return libpq.PGRES_POLLING_FAILED
    request = <object>breq.user

    cdef char *token
    try:
        if (pgconn := _lookup_pgconn(pgconn_ptr)) is None or request._poll is None:
            return libpq.PGRES_POLLING_FAILED

        status = request._poll(pgconn)
        if status == PollingStatus.OK:
            if request.token is not None:
                token = _strdup(request.token.encode())
                free(breq.token)
                breq.token = token
            return libpq.PGRES_POLLING_OK

        elif status == PollingStatus.READING or status == PollingStatus.WRITING:
            if request.altsock is None:
                return libpq.PGRES_POLLING_FAILED
            altsock[0] = <libpq.pq_socktype>request.altsock
            return (
                libpq.PGRES_POLLING_READING
                if status == PollingStatus.READING
                else libpq.PGRES_POLLING_WRITING
            )

    except BaseException:
        pass

    # Failed, or returned an unexpected value.
    try:
        _write_error(request, breq)
    except BaseException:
        pass
    return libpq.PGRES_POLLING_FAILED


cdef void _oauth_cleanup(
    libpq.PGconn *pgconn_ptr, libpq.PGoauthBearerRequest *breq
) noexcept nogil:
    with gil:
        _oauth_cleanup_gil(pgconn_ptr, breq)


cdef void _oauth_cleanup_gil(
    libpq.PGconn *pgconn_ptr, libpq.PGoauthBearerRequest *breq
) noexcept:
    global _live_requests

    if breq.user is NULL:
        return
    request = <object>breq.user
    breq.user = NULL
    Py_DECREF(request)  # the reference taken by _keep_until_cleanup()
    _live_requests -= 1

    free(breq.token)
    breq.token = NULL
    cdef libpq.PGoauthBearerRequestV2 *breq2
    if isinstance(request, _auth.OAuthBearerRequestV2):
        breq2 = <libpq.PGoauthBearerRequestV2 *>breq
        free(<void *>breq2.error)
        breq2.error = NULL

    try:
        if (cleanup := request._cleanup) is not None:
            if (pgconn := _lookup_pgconn(pgconn_ptr)) is not None:
                cleanup(pgconn)
    except BaseException:
        pass


def _clear_after_fork() -> None:
    _pgconns.clear()
    _closing.clear()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_clear_after_fork)


def _live_auth_requests() -> int:
    """Return the number of requests held by the libpq (for testing)."""
    return _live_requests
