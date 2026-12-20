The `!psycopg` module
=====================

Psycopg implements the `Python Database DB API 2.0 specification`__. As such
it also exposes the `module-level objects`__ required by the specification.

.. __: https://www.python.org/dev/peps/pep-0249/
.. __: https://www.python.org/dev/peps/pep-0249/#module-interface

.. module:: psycopg

.. autofunction:: connect

   This is an alias of the class method `Connection.connect`: see its
   documentation for details.

   If you need an asynchronous connection use `AsyncConnection.connect`
   instead.

.. autofunction:: connecting_class

   .. versionadded:: 3.4

.. autofunction:: set_interrupt_exceptions

   If one of these exceptions is raised while a connection is waiting for the
   result of a query, the query is cancelled on the server and the connection
   is left in a usable state, as it happens on Ctrl-C (see
   :ref:`async-ctrl-c`). The exception is then raised as usual.

   By default the exceptions are `!KeyboardInterrupt`, `!SystemExit`,
   `asyncio.CancelledError`. You may want to add the exceptions raised by
   signal handlers in your program, for instance implementing a timeout:
   without it, the connection is left executing the query and further
   commands fail with an error such as *another command is already in
   progress*. For example, using Celery's soft time limit::

       from celery.exceptions import SoftTimeLimitExceeded

       psycopg.set_interrupt_exceptions(
           [*psycopg.get_interrupt_exceptions(), SoftTimeLimitExceeded]
       )

   The setting is global and affects every connection in the process.

   .. versionadded:: 3.4

.. autofunction:: get_interrupt_exceptions

   .. versionadded:: 3.4

.. data:: capabilities

    An object that can be used to verify that the client library used by
    Psycopg implements a certain feature. For instance::

        # Fail at import time if encrypted passwords are not available
        import psycopg
        psycopg.capabilities.has_encrypt_password(check=True)

        # Verify at runtime if a feature can be used
        if psycopg.capabilities.has_hostaddr():
            print(conn.info.hostaddr)
        else:
            print("unknown connection hostaddr")

    :type: `Capabilities`

    .. versionadded:: 3.2


.. rubric:: Exceptions

The standard `DBAPI exceptions`__ are exposed both by the `!psycopg` module
and by the `psycopg.errors` module. The latter also exposes more specific
exceptions, mapping to the database error states (see
:ref:`sqlstate-exceptions`).

.. __: https://www.python.org/dev/peps/pep-0249/#exceptions

.. parsed-literal::

    `!Exception`
    \|__ `Warning`
    \|__ `Error`
        \|__ `InterfaceError`
        \|__ `DatabaseError`
            \|__ `DataError`
            \|__ `OperationalError`
            \|__ `IntegrityError`
            \|__ `InternalError`
            \|__ `ProgrammingError`
            \|__ `NotSupportedError`


.. data:: adapters

   The default adapters map establishing how Python and PostgreSQL types are
   converted into each other.

   This map is used as a template when new connections are created, using
   `psycopg.connect()`. Its `~psycopg.adapt.AdaptersMap.types` attribute is a
   `~psycopg.types.TypesRegistry` containing information about every
   PostgreSQL builtin type, useful for adaptation customisation (see
   :ref:`adaptation`)::

       >>> psycopg.adapters.types["int4"]
       <TypeInfo: int4 (oid: 23, array oid: 1007)>

   :type: `~psycopg.adapt.AdaptersMap`
