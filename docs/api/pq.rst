.. _psycopg.pq:

`pq` -- libpq wrapper module
============================

.. index::
    single: libpq

.. module:: psycopg.pq

Psycopg is built around the libpq_, the PostgreSQL client library, which
performs most of the network communications and returns query results in C
structures.

.. _libpq: https://www.postgresql.org/docs/current/libpq.html

The low-level functions of the library are exposed by the objects in the
`!psycopg.pq` module.


.. _pq-impl:

``pq`` module implementations
-----------------------------

There are actually several implementations of the module, all offering the
same interface. Current implementations are:

- ``python``: a pure-python implementation, implemented using the `ctypes`
  module. It is slower than the others, but it doesn't need a C
  compiler to install. It requires the libpq installed in the system.

- ``c``: a C implementation of the libpq wrapper (more precisely, implemented
  in Cython_). It is much faster than the ``python``
  implementation, however it requires development packages installed on the
  client machine. It can be installed using the ``c`` extra, i.e. running
  ``pip install "psycopg[c]"``.

- ``binary``: a pre-compiled C implementation, bundled with all the required
  libraries. It is the easiest option to deal with, fast to install and it
  should require no development tool or client library, however it may not be
  available for every platform. You can install it using the ``binary`` extra,
  i.e. running ``pip install "psycopg[binary]"``.

.. _Cython: https://cython.org/

The implementation currently used is available in the `~psycopg.pq.__impl__`
module constant.

At import time, Psycopg 3 will try to use the best implementation available
and will fail if none is usable. You can force the use of a specific
implementation by exporting the env var :envvar:`PSYCOPG_IMPL`: importing the
library will fail if the requested implementation is not available::

    $ PSYCOPG_IMPL=c python -c "import psycopg"
    Traceback (most recent call last):
       ...
    ImportError: couldn't import requested psycopg 'c' implementation: No module named 'psycopg_c'

.. envvar:: PSYCOPG_IMPL

    If set, force the use of a specific implementation of the libpq wrapper:
    ``python``, ``c``, or ``binary``.

The classes exposed by the module, such as `PGconn` or `PGresult`, are the
ones of the implementation loaded: they are different classes according to
the implementation in use. To declare the type of these objects in your code,
use the protocols that all the implementations follow, which have the same
names in the `!psycopg.pq.abc` module:

.. code:: python

    from psycopg import pq

    def show_host(pgconn: pq.abc.PGconn) -> None:
        print(pgconn.host)


Module content
--------------

.. autodata:: __impl__

    The choice of implementation is automatic but can be forced by setting the
    :envvar:`PSYCOPG_IMPL` env var.


.. autofunction:: version

    .. seealso:: the :pq:`PQlibVersion()` function


.. autodata:: __build_version__


Objects wrapping libpq structures and functions
-----------------------------------------------

The objects expose the libpq functions with minimal changes. Their names are
the libpq names in snake case, without the ``PQ`` prefix: for instance
`PGconn.exec_params()` wraps :pq:`PQexecParams()`. Strings are passed and
returned as `!bytes`, numbers and enum values as `!int`.

Unlike the libpq functions, the methods raise an exception if the libpq
returns an error code, or if the connection is closed. They also raise
`~psycopg.NotSupportedError` if the function requires a libpq version newer
than the one loaded (see `version()`).

.. autoclass:: PGconn()

    .. autoattribute:: pgconn_ptr

    .. rubric:: Connecting to the database

    .. automethod:: connect
    .. automethod:: connect_start
    .. automethod:: connect_poll
    .. automethod:: finish
    .. automethod:: reset
    .. automethod:: reset_start
    .. automethod:: reset_poll
    .. automethod:: ping
    .. autoattribute:: info

    .. rubric:: Connection status

    .. autoattribute:: status
    .. autoattribute:: transaction_status
    .. automethod:: parameter_status
    .. autoattribute:: db
    .. autoattribute:: user
    .. autoattribute:: password
    .. autoattribute:: host
    .. autoattribute:: hostaddr
    .. autoattribute:: port
    .. autoattribute:: tty
    .. autoattribute:: options
    .. autoattribute:: error_message
    .. automethod:: get_error_message
    .. autoattribute:: protocol_version
    .. autoattribute:: full_protocol_version

        .. versionadded:: 3.3

    .. autoattribute:: server_version
    .. autoattribute:: socket
    .. autoattribute:: backend_pid
    .. autoattribute:: needs_password
    .. autoattribute:: used_password
    .. autoattribute:: used_gssapi

        .. versionadded:: 3.3

    .. autoattribute:: ssl_in_use

    .. rubric:: Executing commands

    .. automethod:: exec_
    .. automethod:: exec_params
    .. automethod:: prepare
    .. automethod:: exec_prepared
    .. automethod:: describe_prepared
    .. automethod:: describe_portal
    .. automethod:: close_prepared
    .. automethod:: close_portal
    .. automethod:: make_empty_result

    .. automethod:: encrypt_password

       .. code:: python

           >>> enc = conn.info.encoding
           >>> encrypted = conn.pgconn.encrypt_password(password.encode(enc), rolename.encode(enc))
           b'SCRAM-SHA-256$4096:...

    .. automethod:: change_password

    .. rubric:: Asynchronous command processing

    .. automethod:: send_query
    .. automethod:: send_query_params
    .. automethod:: send_prepare
    .. automethod:: send_query_prepared
    .. automethod:: send_describe_prepared
    .. automethod:: send_describe_portal
    .. automethod:: send_close_prepared
    .. automethod:: send_close_portal
    .. automethod:: get_result
    .. automethod:: consume_input
    .. automethod:: is_busy
    .. autoattribute:: nonblocking
    .. automethod:: flush
    .. automethod:: set_single_row_mode
    .. automethod:: set_chunked_rows_mode

    .. rubric:: Pipeline mode

    .. autoattribute:: pipeline_status
    .. automethod:: enter_pipeline_mode
    .. automethod:: exit_pipeline_mode
    .. automethod:: pipeline_sync
    .. automethod:: send_flush_request

    .. rubric:: Canceling commands

    .. automethod:: cancel_conn
    .. automethod:: get_cancel

    .. rubric:: Notices and notifications

    .. attribute:: notice_handler
        :type: Callable[[PGresult], None] | None

        A function called when the server sends a notice or warning.

        The function receives a `PGresult` with the notice, whose fields can
        be read with `~PGresult.error_field()`.

        .. seealso:: :pq:`PQsetNoticeReceiver()`

    .. attribute:: notify_handler
        :type: Callable[[PGnotify], None] | None

        A function called when a notification is received.

        The `!PGconn` methods don't call it: Psycopg calls it for each
        notification received while it waits for the results of a command.
        Otherwise, use `notifies()` to retrieve the notifications.

    .. automethod:: notifies

    .. rubric:: COPY operations

    .. automethod:: put_copy_data
    .. automethod:: put_copy_end
    .. automethod:: get_copy_data

    .. rubric:: Tracing

    .. automethod:: trace
    .. automethod:: set_trace_flags
    .. automethod:: untrace

    .. code:: python

        >>> conn.pgconn.trace(sys.stderr.fileno())
        >>> conn.pgconn.set_trace_flags(pq.Trace.SUPPRESS_TIMESTAMPS | pq.Trace.REGRESS_MODE)
        >>> conn.execute("select now()")
        F	13	Parse	 "" "BEGIN" 0
        F	14	Bind	 "" "" 0 0 1 0
        F	6	Describe	 P ""
        F	9	Execute	 "" 0
        F	4	Sync
        B	4	ParseComplete
        B	4	BindComplete
        B	4	NoData
        B	10	CommandComplete	 "BEGIN"
        B	5	ReadyForQuery	 T
        F	17	Query	 "select now()"
        B	28	RowDescription	 1 "now" NNNN 0 NNNN 8 -1 0
        B	39	DataRow	 1 29 '2022-09-14 14:12:16.648035+02'
        B	13	CommandComplete	 "SELECT 1"
        B	5	ReadyForQuery	 T
        <psycopg.Cursor [TUPLES_OK] [INTRANS] (database=postgres) at 0x7f18a18ba040>
        >>> conn.pgconn.untrace()


.. autoclass:: PGresult()

    .. autoattribute:: pgresult_ptr
    .. automethod:: clear

    .. rubric:: Result status

    .. autoattribute:: status
    .. autoattribute:: error_message
    .. automethod:: get_error_message
    .. automethod:: error_field

    .. rubric:: Retrieving query results

    .. autoattribute:: ntuples
    .. autoattribute:: nfields
    .. automethod:: fname
    .. automethod:: ftable
    .. automethod:: ftablecol
    .. automethod:: fformat
    .. automethod:: ftype
    .. automethod:: fmod
    .. automethod:: fsize
    .. autoattribute:: binary_tuples
    .. automethod:: get_value
    .. autoattribute:: nparams
    .. automethod:: param_type

    .. rubric:: Other command results

    .. autoattribute:: command_status
    .. autoattribute:: command_tuples
    .. autoattribute:: oid_value

    .. rubric:: Building results

    .. automethod:: set_attributes


.. autoclass:: Conninfo
    :members:

.. autoclass:: Escaping
    :members:

.. autoclass:: PGcancelConn()

    .. automethod:: start
    .. automethod:: blocking
    .. automethod:: poll
    .. autoattribute:: status
    .. autoattribute:: socket
    .. autoattribute:: error_message
    .. automethod:: get_error_message
    .. automethod:: reset
    .. automethod:: finish

.. autoclass:: PGcancel()
    :members:


.. _pq-auth-data:

Authentication data hooks
-------------------------

.. versionadded:: 3.4

These objects allow a Python program to give the libpq what it needs to
authenticate using OAuth: see :ref:`oauth` for an introduction and examples.
They require the libpq 18 or newer: you can use
`Capabilities.has_oauth_hook() <psycopg.Capabilities.has_oauth_hook>` to
check for it.

An *authentication data hook* is a callable with the signature:

.. function:: hook(request: AuthDataRequest, pgconn: abc.PGconn) -> bool
    :noindex:

    :param request: What the libpq needs: an instance of one of the
        classes below. Use `!isinstance()` to tell the requests apart, and
        ignore the ones you don't know: the libpq may add new ones in the
        future.
    :param pgconn: The connection being authenticated.
    :return: `!True` if the request was handled, `!False` to leave it to the
        libpq.

    Any exception raised makes the authentication fail: the connection
    attempt raises `~psycopg.OperationalError`. The exception is discarded,
    without logging or reporting it: the hook should log what it needs and,
    with the libpq 19 and newer, it can set the
    `~OAuthBearerRequestV2.error` of the request to report the reason in the
    message of the exception raised on the failed connection.

There is one hook for the whole process, set by
`set_auth_data_hook()` and called for every connection. If no hook is set, or
if the hook returns `!False`, the request is handled as if Psycopg had no
hook: by the libpq default, or by the hook installed in the libpq, before
Psycopg's one, by another library in the process.

The hook is called in the thread making the connection, while the libpq is
connecting, so:

- it may read the attributes of `!pgconn` (`~PGconn.info`, `~PGconn.host`,
  `~PGconn.user`...) but it must not perform operations on it, such as
  closing it or polling it: the libpq is in the middle of using it and the
  process would likely crash;
- it must not block, if the connection is async: see
  `OAuthBearerRequest.set_async()`;
- it shouldn't keep a reference to `!pgconn`. It can keep the request, which
  remains valid until the libpq is done with it.

.. function:: set_auth_data_hook(hook: Callable[[AuthDataRequest, abc.PGconn], bool] | None) -> None

    Set the authentication data hook, called for every connection in the
    process.

    :param hook: The function to call, or `!None` to remove the current hook.

    The function replaces the hook previously set: use
    `get_auth_data_hook()` before setting yours, and call the previous hook
    for the requests you don't handle, if you want to play well with other
    libraries. See :ref:`oauth-global-hook`.

    Raise `~psycopg.NotSupportedError` if the libpq version is less than 18.

    .. seealso:: The :pq:`PQsetAuthDataHook()` libpq function.

.. function:: get_auth_data_hook() -> Callable[[AuthDataRequest, abc.PGconn], bool] | None

    Return the authentication data hook, `!None` if none is set.

    Only the hook set by `set_auth_data_hook()` is returned, not the libpq
    default one.

    .. seealso:: The :pq:`PQgetAuthDataHook()` libpq function.


The requests passed to the hook are instances of the following classes:

.. parsed-literal::

    `AuthDataRequest`
    \|__ `PromptOAuthDevice`           the user must authorize the device
    \|__ `OAuthBearerRequest`          a token is needed
        \|__ `OAuthBearerRequestV2`    a token is needed (libpq 19 and newer)

The requests are passed to the hook as the libpq makes them. When it needs a
token, the libpq 18 makes an `OAuthBearerRequest`. The libpq 19 makes an
`OAuthBearerRequestV2` first and, if the hook returns `!False`, it calls the
hook again with an `OAuthBearerRequest`, before falling back on its default.

.. seealso:: :ref:`The OAuth requests <oauth-requests>`, for when the libpq
    makes each of them.


.. class:: AuthDataRequest()

    The base class of the requests passed to an authentication data hook.

    .. attribute:: auth_data_type
        :type: AuthData

        The type of data requested, as the libpq identifies it.


.. class:: PromptOAuthDevice()

    The request to show a device authorization prompt to the user.

    It is made by the device authorization flow implemented by the libpq,
    when the user must visit a web page to authorize the connection. The
    hook should show the information to the user and return `!True`,
    without waiting. If the hook doesn't return `!True` the libpq prints a
    message on stderr. See :ref:`oauth-device-prompt`.

    The request is synchronous only: unlike `OAuthBearerRequest` it has no
    `!set_async()`, so the hook must not block, if the connection is async.

    .. seealso:: The `PGpromptOAuthDevice`__ libpq structure, passed with a
        `!PQAUTHDATA_PROMPT_OAUTH_DEVICE` request.

        .. __: https://www.postgresql.org/docs/current/libpq-oauth.html#LIBPQ-OAUTH-AUTHDATA-PROMPT-OAUTH-DEVICE

    .. attribute:: verification_uri
        :type: str

        The address the user must visit.

    .. attribute:: user_code
        :type: str

        The code the user must enter in the page.

    .. attribute:: verification_uri_complete
        :type: str | None

        An address including the code, if the provider offers one: suitable
        for a link, or a QR code.

    .. attribute:: expires_in
        :type: int

        The number of seconds the user has to complete the authorization.


.. class:: OAuthBearerRequest()

    The request for an OAuth bearer token.

    The hook either sets the `token` and returns `!True`, or, if the token
    can't be obtained without blocking, calls `set_async()` and returns
    `!True`. See :ref:`oauth-hook` and :ref:`oauth-async`.

    .. seealso:: The `PGoauthBearerRequest`__ libpq structure, passed with a
        `!PQAUTHDATA_OAUTH_BEARER_TOKEN` request.

        .. __: https://www.postgresql.org/docs/current/libpq-oauth.html#LIBPQ-OAUTH-AUTHDATA-OAUTH-BEARER-TOKEN

    The libpq 19 and newer make this request only if the hook didn't handle
    an `OAuthBearerRequestV2`.

    .. attribute:: openid_configuration
        :type: str | None

        The URL of the OAuth discovery document of the provider.

    .. attribute:: scope
        :type: str | None

        The space-separated scopes required by the server, if known.

    .. attribute:: token
        :type: str | None

        The bearer token to send to the server, to be set by the hook.

    .. method:: set_async(poll: Callable[[abc.PGconn], PollingStatus], \
            cleanup: Callable[[abc.PGconn], None]) -> None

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

    .. attribute:: altsock
        :type: int | None

        The file descriptor of the socket to wait for, when `!poll()` returns
        `!READING` or `!WRITING`. The connection is waited on this socket
        instead of on its own one.


.. class:: OAuthBearerRequestV2()

    The request for an OAuth bearer token made by the libpq 19 and newer: an
    `OAuthBearerRequest` with the following additions.

    You can use `Capabilities.has_oauth_hook_v2()
    <psycopg.Capabilities.has_oauth_hook_v2>` to check if the libpq makes
    this type of request.

    .. seealso:: The `PGoauthBearerRequestV2`__ libpq structure, passed with
        a `!PQAUTHDATA_OAUTH_BEARER_TOKEN_V2` request.

        .. __: https://www.postgresql.org/docs/current/libpq-oauth.html#LIBPQ-OAUTH-AUTHDATA-OAUTH-BEARER-TOKEN-V2

    .. attribute:: issuer
        :type: str

        The identifier of the provider, as in the ``oauth_issuer`` connection
        parameter.

    .. attribute:: error
        :type: str | None

        A message describing why a token couldn't be obtained, which the
        hook may set before failing, raising an exception. The libpq includes
        it in the message of the exception raised on the failed connection.


Data structures
---------------

.. autoclass:: PGnotify()
    :members:

.. autoclass:: ConninfoOption()
    :members:

.. autoclass:: PGresAttDesc()
    :members:


Enumerations
------------

.. autoclass:: ConnStatus
    :members:

    There are other values in this enum, but only `OK` and `BAD` are seen
    after a connection has been established. Other statuses might only be seen
    during the connection phase and are considered internal.
    `ALLOCATED` is only expected to be returned by `PGcancelConn.status`.

    .. seealso:: :pq:`PQstatus()` and :pq:`PQcancelStatus()` return this value.


.. autoclass:: PollingStatus
    :members:

    .. seealso:: :pq:`PQconnectPoll` for a description of these states.


.. autoclass:: TransactionStatus
    :members:

    .. seealso:: :pq:`PQtransactionStatus` for a description of these states.


.. autoclass:: ExecStatus
    :members:

    .. seealso:: :pq:`PQresultStatus` for a description of these states.


.. autoclass:: PipelineStatus
    :members:

    .. seealso:: :pq:`PQpipelineStatus` for a description of these states.


.. autoclass:: Format
    :members:


.. autoclass:: DiagnosticField
    :members:

    .. seealso:: :pq:`PQresultErrorField` for a description of these values,
        or the attributes of `~psycopg.errors.Diagnostic`, which expose them.


.. autoclass:: Ping
    :members:

    .. seealso:: :pq:`PQpingParams` for a description of these values.

.. autoclass:: Trace
    :members:

    .. seealso:: :pq:`PQsetTraceFlags` for a description of these values.


.. class:: AuthData

    The type of data requested to an :ref:`authentication data hook
    <pq-auth-data>`.

    It is usually found as the `AuthDataRequest.auth_data_type` attribute of
    the request received by the hook.

    .. versionadded:: 3.4

    .. seealso:: The `PGauthData`__ libpq enum.

        .. __: https://www.postgresql.org/docs/current/libpq-oauth.html#LIBPQ-OAUTH-AUTHDATA-HOOKS-TYPES

    .. attribute:: PROMPT_OAUTH_DEVICE

        The user must visit a device authorization URL: a
        `PromptOAuthDevice` request.

    .. attribute:: OAUTH_BEARER_TOKEN

        The server requests an OAuth bearer token: an `OAuthBearerRequest`,
        from the libpq 18.

    .. attribute:: OAUTH_BEARER_TOKEN_V2

        The server requests an OAuth bearer token: an
        `OAuthBearerRequestV2`, from the libpq 19 and newer, which makes
        available the `~OAuthBearerRequestV2.issuer` and receives the
        `~OAuthBearerRequestV2.error`.
