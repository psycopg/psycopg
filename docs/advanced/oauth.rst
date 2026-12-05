.. currentmodule:: psycopg

.. index::
    single: OAuth
    single: Authentication; OAuth

.. _oauth:

OAuth authentication
====================

.. versionadded:: 3.4

PostgreSQL 18 can authenticate clients using `OAuth 2`__ bearer tokens,
released by an identity provider (Keycloak, Microsoft Entra ID, Okta...)
instead of a password stored in the database. The server asks for a token
when the :file:`pg_hba.conf` rule matching the connection uses the ``oauth``
method; the client must present one valid for that server.

.. __: https://www.postgresql.org/docs/current/auth-oauth.html

The libpq knows only one way to obtain a token by itself: the `device
authorization flow`__, in which the user visits a web page and types a code,
and it prints the instructions for the user on the standard error. This
`builtin flow`__ has some limitations:

- it is only available if the libpq was `built with libcurl support`__
  (``--with-libcurl``);
- it is implemented in a separate module of the libpq, which some
  distributions ship in a package of its own, to be installed together with
  the libpq;
- it is not supported on Windows;
- it works with async connections, but the request to :ref:`show the
  instructions to the user <oauth-device-prompt>` is synchronous only.

.. __: https://datatracker.ietf.org/doc/html/rfc8628
.. __: https://www.postgresql.org/docs/current/libpq-oauth.html
.. __: https://www.postgresql.org/docs/current/install-make.html#CONFIGURE-OPTION-WITH-LIBCURL

An application can take part in the authentication instead: the libpq calls
its `authentication data hook`__ to ask for a token, before trying the
builtin flow, and to show the device authorization prompt. Psycopg exposes
this hook, so that a Python program can:

.. __: https://www.postgresql.org/docs/current/libpq-oauth.html#LIBPQ-OAUTH-AUTHDATA-HOOKS

- provide a token obtained in any way: from a cache, from the service account
  of the application, from the web session of the user...
- show the device authorization prompt to the user, instead of writing on
  stderr.

The feature requires the libpq 18 or newer on the client: you can check for
it using `Capabilities.has_oauth_hook()`. Some details, pointed out below,
are only available from the libpq 19, which makes requests of a newer type
(`~pq.OAuthBearerRequestV2`): you can check for it using
`Capabilities.has_oauth_hook_v2()`.

.. note::

    The objects described here are low-level: they expose what the libpq
    offers, they don't implement the OAuth flows. Obtaining a token from the
    provider, caching it, refreshing it, is the task of your program, or of a
    library built on these hooks.


The connection parameters
-------------------------

A connection using OAuth must specify at least the parameters
oauth_issuer_ and oauth_client_id_, in the connection string or as
`~Connection.connect()` keyword arguments. They are libpq parameters,
described in the PostgreSQL documentation together with the optional
oauth_scope_ and oauth_client_secret_; their values are established by your
OAuth provider.

.. _oauth_issuer: https://www.postgresql.org/docs/current/libpq-connect.html#LIBPQ-CONNECT-OAUTH-ISSUER
.. _oauth_client_id: https://www.postgresql.org/docs/current/libpq-connect.html#LIBPQ-CONNECT-OAUTH-CLIENT-ID
.. _oauth_scope: https://www.postgresql.org/docs/current/libpq-connect.html#LIBPQ-CONNECT-OAUTH-SCOPE
.. _oauth_client_secret: https://www.postgresql.org/docs/current/libpq-connect.html
    #LIBPQ-CONNECT-OAUTH-CLIENT-SECRET

.. code:: python

    conn = psycopg.connect(
        "host=db.example.com dbname=app",
        oauth_issuer="https://auth.example.com/realms/acme",
        oauth_client_id="my-app",
    )

Without a hook the connection above uses the device authorization flow of the
libpq, or fails if it is not available.

.. seealso::

    - `OAuth Support`__ in the libpq documentation, for the details of the
      builtin flow and of its requirements.
    - `Debugging and Developer Settings`__, for the `!PGOAUTHDEBUG`
      environment variable, useful (and dangerous) while testing.

    .. __: https://www.postgresql.org/docs/current/libpq-oauth.html
    .. __: https://www.postgresql.org/docs/current/libpq-oauth.html#LIBPQ-OAUTH-DEBUGGING


.. _oauth-hook:

Providing a token
-----------------

An authentication data hook is a function called by the libpq when it needs
something from the application. It receives a *request*, an instance of a
subclass of `~pq.AuthDataRequest`, and the `~pq.PGconn` being connected, and
returns `!True` if it handled the request, `!False` if it didn't.

.. _oauth-requests:

The libpq makes different requests, depending on what it needs and on its
version. Each kind of request is passed to the hook as an instance of a
different class:

.. parsed-literal::

    `~pq.AuthDataRequest`
    \|__ `~pq.PromptOAuthDevice`           the user must authorize the device
    \|__ `~pq.OAuthBearerRequest`          a token is needed
        \|__ `~pq.OAuthBearerRequestV2`    a token is needed (libpq 19 and newer)

The class is chosen by the type of request that the libpq makes, which is
also available as the request's `~pq.AuthDataRequest.auth_data_type`. The
requests come in sequence, during the same authentication:

1. When the server asks for a token, the libpq makes an
   `~pq.OAuthBearerRequest` (the libpq 19 makes an `~pq.OAuthBearerRequestV2`
   first: see the note below about how the two interact). If the hook
   provides the token, the authentication goes on with it, and the hook
   receives no other request.

2. If the hook doesn't provide a token, the libpq runs its builtin device
   authorization flow, if available. When the user has to act, it makes a
   `~pq.PromptOAuthDevice` request (see :ref:`oauth-device-prompt`).

So a hook only receives a `!PromptOAuthDevice` after declining the token
request. A hook that only wants to show the prompt, and leaves obtaining the
token to the libpq, must return `!False` for the token request.

Since `!OAuthBearerRequestV2` is a subclass of `!OAuthBearerRequest`, a hook
checking for ``isinstance(request, pq.OAuthBearerRequest)`` receives both. A
future libpq may make requests of types unknown to Psycopg: they are not
passed to the hook, and the libpq handles them as if Psycopg had not
installed its hook.

The `request for a token`__ is an `~pq.OAuthBearerRequest`: the hook sets its
`~pq.OAuthBearerRequest.token` attribute and returns `!True`. The hook is
registered using `pq.set_auth_data_hook()`:

.. code:: python

    from psycopg import pq

    def provide_token(request: pq.AuthDataRequest, pgconn: pq.abc.PGconn) -> bool:
        if not isinstance(request, pq.OAuthBearerRequest):
            return False

        request.token = my_get_token(request.openid_configuration, request.scope)
        return True

    pq.set_auth_data_hook(provide_token)

    # Later, anywhere in the program
    conn = psycopg.connect(conninfo)

The `!pgconn` is an instance of the `~pq.PGconn` class of the :ref:`pq
implementation <pq-impl>` in use: in type annotations use the protocol
`!pq.abc.PGconn`, implemented by all of them.

.. __: https://www.postgresql.org/docs/current/libpq-oauth.html#LIBPQ-OAUTH-AUTHDATA-OAUTH-BEARER-TOKEN

There is one hook, global for the process: it is called for every connection
requiring a token, including the ones made by a :ref:`connection pool
<connection-pools>` or by a library you don't control. It is called at every
new connection, so it is the right place to return a cached token and to renew
it when it is about to expire.

The request describes what the server wants
(`~pq.OAuthBearerRequest.openid_configuration`,
`~pq.OAuthBearerRequest.scope`); an `~pq.OAuthBearerRequestV2` also has the
`~pq.OAuthBearerRequestV2.issuer`. If the program connects to different
servers, or on behalf of different users, the hook can tell the connections
apart looking at the `!pgconn`: for instance at its `~pq.PGconn.host`,
`~pq.PGconn.user`, `~pq.PGconn.db`, or at the `!oauth_client_id` in
`pgconn.info <pq.PGconn.info>`.

.. warning::

    In a hook you may read the attributes of the `~pq.PGconn`, but you must
    not use it to do anything else (run queries, `~pq.PGconn.finish()`
    it...): the libpq is in the middle of using it and the process would
    likely crash. You shouldn't keep a reference to it either.

If the hook returns `!False`, or if no hook is set, the libpq does what it
would have done without Psycopg: the device authorization flow, if available.

.. note::

    Psycopg passes the hook every request made by the libpq. From the libpq
    19, if the hook returns `!False` for an `~pq.OAuthBearerRequestV2`, the
    libpq calls it again, for the same connection, with a request of the
    older type (an `~pq.OAuthBearerRequest` which is not an
    `!OAuthBearerRequestV2`), before trying its own flow. A hook handling
    both types would repeat its work, for instance retrying a token request
    which has just failed. To avoid it, the hook can handle only one of the
    two types, and return `!False` at once for the other.


.. _oauth-global-hook:

Sharing the hook
----------------

Because there is only one hook, a well behaved library doesn't just replace
the one it finds: it calls it for the requests it doesn't handle.

.. code:: python

    previous_hook = pq.get_auth_data_hook()

    def my_hook(request: pq.AuthDataRequest, pgconn: pq.abc.PGconn) -> bool:
        if is_my_business(request, pgconn):
            ...
            return True
        elif previous_hook:
            return previous_hook(request, pgconn)
        else:
            return False

    pq.set_auth_data_hook(my_hook)


.. _oauth-async:

Hooks and async connections
---------------------------

The libpq calls the hook while it is connecting, and it waits for it to
return. If obtaining the token takes time (an HTTP request to the provider, a
user who has to authorize the access...) a sync connection can just block, as
it does for the rest of the connection attempt.

.. note::

    The time spent in a blocking hook is not limited by the
    ``connect_timeout`` parameter: use a timeout on your requests.

For an `AsyncConnection` the hook is called in the event loop thread, so it
must not block. It can't be a coroutine either, because the libpq calls it
from C. Instead the hook starts obtaining the token and returns immediately,
after telling the libpq how to check for the result calling
`~pq.OAuthBearerRequest.set_async()`:

- `!poll()` is a function that the libpq calls to know how the work is going.
  It returns `~pq.PollingStatus.OK`, after setting the token on the request,
  or `~pq.PollingStatus.READING` (or `!WRITING`), after setting
  `~pq.OAuthBearerRequest.altsock` to a socket to wait for: the libpq will call
  `!poll()` again when the socket is readable (or writable).
- `!cleanup()` is a function called when the libpq doesn't need the request
  anymore, successful or not, to release the resources allocated.

Both functions receive the `!pgconn` as argument.

The hook is the same for sync and async connections, so it needs to know
which one it is working for. `psycopg.connecting_class()` returns the class
whose `!connect()` method is making the connection: if that method is a
coroutine function, the connection is async, and the hook must not block:

.. code:: python

    from inspect import iscoroutinefunction

    def my_hook(request: pq.AuthDataRequest, pgconn: pq.abc.PGconn) -> bool:
        cls = psycopg.connecting_class(pgconn)
        if cls and iscoroutinefunction(cls.connect):
            # Don't block: start the work and call request.set_async()
            return provide_token_async(request, pgconn)
        else:
            # Blocking is fine
            return provide_token(request, pgconn)

    pq.set_auth_data_hook(my_hook)


.. _oauth-device-prompt:

Showing the device authorization prompt
---------------------------------------

If the hook doesn't provide a token, and the libpq supports it, the libpq runs
the device authorization flow. When the user has to act, it makes a
`~pq.PromptOAuthDevice` request: the hook can show its content in the user
interface of the program and return `!True`. Returning `!False` leaves the
libpq to print the message on stderr.

.. code:: python

    def show_prompt(request: pq.AuthDataRequest, pgconn: pq.abc.PGconn) -> bool:
        if not isinstance(request, pq.PromptOAuthDevice):
            return False

        my_show_message(
            f"Please visit {request.verification_uri}"
            f" and enter the code {request.user_code}"
        )
        return True

    pq.set_auth_data_hook(show_prompt)

The hook only has to display the message, not to wait for the user: the libpq
keeps on asking the provider until the user is done, or until the request
expires, after `~pq.PromptOAuthDevice.expires_in` seconds.

This request is synchronous only, also for async connections: there is no
equivalent of `~pq.OAuthBearerRequest.set_async()` for it. With an
`AsyncConnection` the hook is called in the event loop thread and must return
without blocking.

.. note::

    The device authorization flow requires a libpq `built with libcurl
    support`__ and its OAuth module installed, and it is not available on
    Windows. The libpq included in the Psycopg binary packages might not
    implement it. Where the flow is missing the connection fails, unless a
    hook provides the token, which works with any libpq from version 18.

    .. __: https://www.postgresql.org/docs/current/install-make.html#CONFIGURE-OPTION-WITH-LIBCURL


.. _oauth-errors:

Errors
------

If the hook can't satisfy a request it should handle, it can raise an
exception, of any type: the authentication fails and the connection attempt
raises an `OperationalError`.

The exception itself is discarded: Psycopg doesn't log it, and its message
doesn't appear in the exception raised on the failed connection. If you want
to keep track of the failure, you should log it yourself in the hook, before
raising.

From the libpq 19 the request is an `~pq.OAuthBearerRequestV2`: before raising,
the hook can set its `~pq.OAuthBearerRequestV2.error` attribute to a message
that the libpq includes in the message of the exception raised on the failed
connection. With the libpq 18 that message doesn't say why the authentication
failed.

.. code:: python

    def provide_token(request: pq.AuthDataRequest, pgconn: pq.abc.PGconn) -> bool:
        if not isinstance(request, pq.OAuthBearerRequest):
            return False

        if (token := my_token_cache.get(pgconn.host)) is None:
            logger.warning("no token available for %r", pgconn.host)
            if isinstance(request, pq.OAuthBearerRequestV2):
                request.error = "you are not logged in"
            raise LookupError("no token available")

        request.token = token
        return True

    pq.set_auth_data_hook(provide_token)

    try:
        conn = psycopg.connect(conninfo)
    except psycopg.OperationalError as ex:
        print(ex)  # With the libpq 19: connection failed: [...] you are not logged in

The same is true for an exception raised by the `!poll()` function of an
:ref:`async request <oauth-async>`.

Returning `!False` is not a failure: it means "not for me", and the request
is left to the libpq.
