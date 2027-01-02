.. currentmodule:: psycopg

.. _connecting:

Connecting to the database
==========================

`Connection.connect()` and `AsyncConnection.connect()` open a new database
session. Most of the connection parameters are interpreted by the libpq, the
PostgreSQL client library, whose `accepted parameters`__ are documented in the
PostgreSQL manual. However, Psycopg performs some of the connection steps
itself, for instance in order to connect without blocking in :ref:`async
<async>` programs. This page describes how the parameters are collected and
used.

.. __: https://www.postgresql.org/docs/current/libpq-connect.html
       #LIBPQ-PARAMKEYWORDS


Connection strings and parameters
---------------------------------

The connection parameters can be specified in a `connection string`__, either
as a list of ``keyword=value`` pairs or as a URI, or as keyword arguments:

.. code:: python

    conn = psycopg.connect("dbname=test user=postgres host=db.example.com")
    conn = psycopg.connect("postgresql://postgres@db.example.com/test")
    conn = psycopg.connect(dbname="test", user="postgres", host="db.example.com")

If both are used, the keyword arguments override the parameters in the
connection string; keyword arguments with value `!None` are ignored. This makes
it easy, for instance, to read a base connection string from the configuration
and to change a few parameters in the program:

.. code:: python

    conn = psycopg.connect(settings.DATABASE_URL, application_name="batch")

The keyword arguments that configure the Python objects, such as `!autocommit`
or `!row_factory`, are not connection parameters and are not sent to the
libpq. The functions in the `psycopg.conninfo` module allow you to parse and
manipulate connection strings in the same way.

.. __: https://www.postgresql.org/docs/current/libpq-connect.html
       #LIBPQ-CONNSTRING


.. _connection-params-sources:

Where the parameters come from
------------------------------

The parameters not specified in the connection string can also be set in
other ways. In order of precedence:

1. the connection string and the keyword arguments;
2. the `connection service file`__, if a ``service`` is specified, in the
   connection string or in the :envvar:`PGSERVICE` environment variable;
3. the `environment variables`__, such as :envvar:`PGHOST` or
   :envvar:`PGDATABASE`;
4. the default values compiled in the libpq.

The password can also be stored in a `password file`__.

.. note::

    The parameters that Psycopg handles itself, described in the next
    section, are only read from the connection string and from the
    environment variables, not from the service file.

.. __: https://www.postgresql.org/docs/current/libpq-pgservice.html
.. __: https://www.postgresql.org/docs/current/libpq-envars.html
.. __: https://www.postgresql.org/docs/current/libpq-pgpass.html


.. _connection-attempts:

Connection attempts
-------------------

A connection string may describe more than one server to try, and a server
name may correspond to more than one address. The libpq can try them in turn,
but it doesn't apply ``connect_timeout`` when using its non-blocking
functions, which Psycopg uses both in sync and in async connections. Psycopg
therefore splits the connection in separate attempts itself, which are tried
in order until one succeeds:

- If more than one host is specified, separated by commas, in the ``host``
  or ``hostaddr`` parameters (see `multiple hosts`__), each host is a separate
  attempt, with its matching ``port``, if several are specified too.

- Host names are resolved by Psycopg; if a name resolves to several addresses,
  each of them is a separate attempt. In async connections the resolution
  doesn't block. IP addresses, local socket paths, and hosts with a
  ``hostaddr`` are not resolved.

- With ``load_balance_hosts=random`` the attempts are tried in random order,
  to distribute the connections among the servers. The parameter requires
  libpq 16 or newer.

- ``target_session_attrs`` is checked on every attempt. With the value
  ``prefer-standby``, all the attempts are made first accepting only a
  standby server, then again accepting any server.

- ``connect_timeout`` applies to each attempt. Fractions of a second, such
  as ``0.5``, are used as given. If it is not specified, or if it is 0 or
  negative, Psycopg still uses a default timeout, where the libpq would wait
  indefinitely.

If no attempt succeeds, `!connect()` raises an `OperationalError` reporting
the errors of all the attempts.

.. warning::

    Other programs using the libpq, such as :program:`psql`, handle
    fractional values of ``connect_timeout`` differently according to the
    libpq version: older versions truncate them to an integer, recent ones
    reject them. If a connection string is also used by other programs, use
    only integer values for the timeout.

.. __: https://www.postgresql.org/docs/current/libpq-connect.html
       #LIBPQ-MULTIPLE-HOSTS

The `psycopg._dns` module contains experimental functions to customise the
name resolution, for instance to use SRV records.


.. _logging:

Connection logging
------------------

Psycopg uses the stdlib `logging` module to report the operations happening at
connection time. If you experience slowness or random failures on connection
you can set the ``psycopg`` logger at ``DEBUG`` level to read the operations
performed.

A very simple example of logging configuration may be the following:

.. code:: python

    import logging
    import psycopg

    logging.basicConfig(level=logging.DEBUG, format="%(asctime)s %(levelname)s %(message)s")

    logging.getLogger("psycopg").setLevel(logging.DEBUG)

    psycopg.connect("host=192.0.2.1,localhost connect_timeout=10")

In this example Psycopg will first try to connect to a non-responsive server,
only stopping after hitting the timeout, and will move on to a working server.
The resulting log might look like:

.. code:: text

    2045-05-10 11:45:54,364 DEBUG connection attempt: host: '192.0.2.1', port: None, hostaddr: '192.0.2.1'
    2045-05-10 11:45:54,365 DEBUG connection started: <psycopg_c.pq.PGconn [STARTED] at 0x79dff6d26160>
    2045-05-10 11:45:54,365 DEBUG connection polled: <psycopg_c.pq.PGconn [MADE] at 0x79dff6d26160>
    2045-05-10 11:46:04,392 DEBUG connection failed: host: '192.0.2.1', port: None, hostaddr: '192.0.2.1': connection timeout expired
    2045-05-10 11:46:04,392 DEBUG connection attempt: host: 'localhost', port: None, hostaddr: '127.0.0.1'
    2045-05-10 11:46:04,393 DEBUG connection started: <psycopg_c.pq.PGconn [STARTED] at 0x79dff6d26160>
    2045-05-10 11:46:04,394 DEBUG connection polled: <psycopg_c.pq.PGconn [MADE] at 0x79dff6d26160>
    2045-05-10 11:46:04,394 DEBUG connection polled: <psycopg_c.pq.PGconn [SSL_STARTUP] at 0x79dff6d26160>
    2045-05-10 11:46:04,411 DEBUG connection polled: <psycopg_c.pq.PGconn [SSL_STARTUP] at 0x79dff6d26160>
    2045-05-10 11:46:04,413 DEBUG connection polled: <psycopg_c.pq.PGconn [SSL_STARTUP] at 0x79dff6d26160>
    2045-05-10 11:46:04,423 DEBUG connection polled: <psycopg_c.pq.PGconn [MADE] at 0x79dff6d26160>
    2045-05-10 11:46:04,424 DEBUG connection polled: <psycopg_c.pq.PGconn [AWAITING_RESPONSE] at 0x79dff6d26160>
    2045-05-10 11:46:04,426 DEBUG connection polled: <psycopg_c.pq.PGconn [IDLE] (host=localhost database=piro) at 0x79dff6d26160>
    2045-05-10 11:46:04,426 DEBUG connection succeeded: host: 'localhost', port: None, hostaddr: '127.0.0.1'
