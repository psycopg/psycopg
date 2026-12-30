.. currentmodule:: psycopg

.. index::
    single: Release notes
    single: News

``psycopg`` release notes
=========================

Future releases
---------------

Psycopg 3.4.0 (unreleased)
^^^^^^^^^^^^^^^^^^^^^^^^^^

.. rubric:: New top-level features

- Add support for :ref:`OAuth authentication <oauth>`: the
  `pq.set_auth_data_hook()` function allows a program to provide OAuth tokens
  and to display the device authorization prompt (:ticket:`#1162`).
- Add support for :ref:`free-threaded Python <free-threading>` builds, from
  Python 3.14, including binary packages (:ticket:`#1095`).
- Add `~psycopg.types.datetime.register_infinity_adapters()` to map between
  Python min/max dates, timestamps, intervals and PostgreSQL infinity
  (:ticket:`#1368`).
- Add `~types.catalog.Lsn`, `~types.catalog.Xid`, `~types.catalog.Xid8`,
  `~types.catalog.Cid`, `~types.catalog.Tid` objects for :ref:`catalog types
  adaptation <adapt-catalog>`. Values of type :sql:`pg_lsn`, :sql:`xid`,
  :sql:`xid8`, :sql:`cid`, :sql:`tid` are now returned as these objects
  instead of `!str`. Add `~types.catalog.register_catalog_vectors()` to load
  :sql:`int2vector` and :sql:`oidvector` values as sequences of numbers
  (:ticket:`#320, #1322`).
- Add the `~types.numeric.Oid8` wrapper to dump Python `!int` to the
  PostgreSQL 19 :sql:`oid8` data type (:ticket:`#1514`).
- Pass the notices received while connecting to the first handler added with
  `~Connection.add_notice_handler()`. Previously they were lost
  (:ticket:`#1291`).
- Disable :ref:`prepared statements <pgbouncer>` by default when connecting
  through PgBouncer 1.26 or newer, if it reports that it doesn't support them
  (:ticket:`#1614`).

.. rubric:: Performance improvements

- List dumping to arrays ported to C, resulting in 3 to 20x speedup
  (:ticket:`#1539`).
- Faster dumping of big `!int` values in text format in the C implementation
  (:ticket:`#1567`).
- Faster loading of :sql:`timestamptz` values in the C implementation when
  the connection timezone is UTC (:ticket:`#1579`).
- Faster dumping of `!date` and `!datetime` in text format in the C
  implementation (:ticket:`#1580`).

.. rubric:: Other changes

- `Connection.close()` cancels a query running on the connection, for example
  in another thread, and waits for the connection to be released. Previously
  the query was left running on the server and the other thread might have
  received inconsistent errors (:ticket:`#608`).
- Fix registering adapters and types from several threads at the same time,
  which might lose some of them (:ticket:`#1095`).
- Add several missing libpq functions (:ticket:`#1500`).
- Drop support for Python 3.10 (:ticket:`#1546`).


Psycopg 3.3.12 (unreleased)
^^^^^^^^^^^^^^^^^^^^^^^^^^^

- Close the prepared statements at protocol level, instead of using
  :sql:`DEALLOCATE ALL`, after a rollback or a schema change, if the client
  libpq is version 17 or newer. This avoids pinning the RDS Proxy sessions
  (:ticket:`#1105`).
- Don't send an unneeded Flush message at the end of a :ref:`pipeline
  <pipeline-mode>` and of `~Cursor.executemany()`. After it, RDS Proxy didn't
  release the connection until the next query (:ticket:`#1105`).
- Fix calling `~adapt.AdaptersMap.register_loader()` on the adapters of a
  binary server-side cursor already executed, or during
  `~Cursor.stream()`. Previously data might be loaded incorrectly or the C
  implementation might crash (:ticket:`#1612`).
- Fix dumping numpy integers by `~Copy.write_row()` after
  `~Copy.set_types()`, if numpy is imported after the first use of the
  dumpers (:ticket:`#1618`).


Current release
---------------

Psycopg 3.3.11
^^^^^^^^^^^^^^

- Fix the first use from several threads of a dumper registered by class
  name, such as the `~uuid.UUID` one, which might fail with "cannot adapt
  type" (from :ticket:`#1095`).
- Release the query result when a cursor is closed. Previously it was kept in
  memory as long as the cursor object was alive (:ticket:`#1547`).
- Fix `ClientCursor.mogrify()` discarding the results of a previous query
  (:ticket:`#1550`).
- Fix dumping `~types.numeric.IntNumeric` as :sql:`numeric` in binary format
  (:ticket:`#1553`).
- Raise `!DataError` loading :sql:`interval` values whose number of days
  doesn't fit a `!timedelta` (:ticket:`#1552`).
- Fix loading :sql:`bytea` arrays in text format with ``bytea_output`` set
  to ``escape`` in the C implementation (:ticket:`#1555`).
- Fix `~Connection.rollback()` possibly raising `~errors.PipelineAborted`
  after a failed `~Connection.commit()` in pipeline mode (:ticket:`#1563`).
- Fix dumping of NaN with sign or with payload (:ticket:`#1564`).
- Raise `!DataError` loading infinite :sql:`interval` values in text format,
  instead of returning a zero `!timedelta`. Also reject malformed intervals in
  the C implementation (:ticket:`#1569`).
- Fix the prepared statements cache keeping a statement which was not prepared
  on the server, because the pipeline was aborted before the statement was
  parsed (:ticket:`#1570`).
- Fix out-of-bounds memory access in the C implementation loading malformed
  arrays, or binary values of unexpected length, from a malicious server:
  raise `!DataError` instead (:ticket:`#1571`).
- Don't close the connection if a query, interrupted by Ctrl-C or by a task
  cancellation, fails before the cancellation takes effect (:ticket:`#1573`).
- Fix `Pipeline.sync()` hanging when `~pq.PGconn.flush()` leaves unsent
  bytes in libpq's output buffer (:ticket:`#1581`).
- Fix prepared statements not discarded on :sql:`DISCARD ALL`,
  :sql:`DEALLOCATE ALL`, :sql:`ROLLBACK`, and other statements invalidating
  them, if the same statement was already executed on the connection
  (:ticket:`#1585`).
- Fix loading in text format a composite type with a single field, when the
  field is NULL (:ticket:`#1589`).


Psycopg 3.3.10
^^^^^^^^^^^^^^

- Fix dumping nested empty lists in binary :sql:`COPY` after
  `~Copy.set_types()`, or wherever the array type is known (:ticket:`#1349`).
- Raise `!DataError` dumping out-of-range numbers to binary int2, int4, int8,
  oid, float4. Previously the C implementation could send a wrong value
  (:ticket:`#1498`).
- Fix `!json` and `!jsonb` loading and dumping when the connection encoding
  is not UTF-8 (:ticket:`#1504`).
- Add loaders for the PostgreSQL 19 :sql:`oid8` data type (:ticket:`#1510`).
- Fix possible segfault calling `pq.PGresult` methods with invalid arguments
  after the connection that created the result was closed (:ticket:`#1511`).
- Speed up concurrent connections by reducing GIL contention (:ticket:`#1516`).
- Fix connection refused on Windows reported as a timeout, after waiting for
  the whole `!connect_timeout` (:ticket:`#1519`).
- Don't try to resolve a ``host`` starting with ``@`` as a hostname: libpq
  connects to it as a Unix-domain socket in the abstract namespace
  (:ticket:`#1524`).
- Fix prepared statements leaked on the server if the query is empty or fails
  on execution, for instance using `!prepare_threshold=0` (:ticket:`#1530`).
- Don't raise `!DataError` dumping a list containing the same list object
  more than once (:ticket:`#1535`).
- Fix registering a dumper by class name if a dumper is already registered or
  was already used for the same class (:ticket:`#1540`).
- Add support for PyPy 3.12 (:ticket:`#1541`).


Psycopg 3.3.9
^^^^^^^^^^^^^

- Use the wait functions of the C package on Windows too. They were disabled
  because of excessive CPU usage, fixed in Psycopg 3.2.11 (:ticket:`#645`).
- Fix binary dumping of `!Int4Range` and other typed ranges and multiranges
  (:ticket:`#1157`).
- Fix dumping of Decimal 0 with large exponent (part of :ticket:`#1414`).
- Close the connection if the query cancellation following a Ctrl-C or a
  task cancellation is interrupted again, instead of leaving it stuck in
  ACTIVE state (:ticket:`#1435`).
- Limit the memory used by :sql:`COPY FROM` if the server consumes data
  slower than it is produced. Add a `!flush_threshold` parameter to
  `~copy.LibpqWriter` to tune it (:ticket:`#1437`).
- Don't wait on the event loop when the socket is already writable, which
  made pipeline mode, `~AsyncCursor.executemany()` and `~AsyncCopy.write()`
  on async connections several times slower than on sync ones
  (:ticket:`#1468`).
- Fix client-side quoting of negative zero floats and decimals, which could
  produce a ``--`` SQL comment (:ticket:`#1480`).
- Raise `DataError` instead of `!ValueError` when registering a composite
  whose name or attributes are not valid namedtuple names, for instance Python
  keywords (:ticket:`#1482`).
- Speed up the sync wait function in the C package, in particular when the
  connection doesn't need to wait, for instance at every `~Copy.write()`
  (:ticket:`#1484`).
- Don't replace the exception raised in a :sql:`COPY` block, for instance an
  interruption, with an error terminating the operation (:ticket:`#1486`).
- Fix `~copy.QueuedLibpqWriter` hanging forever, instead of raising the
  error, if sending data to the server fails while its queue is full
  (:ticket:`#1489`).
- Performance improvements to list dumping (:tickets:`#1490, #1491`).
- 2.5x faster UUID loading in the C package (:ticket:`#1494`).
- Reduce the size of the binary packages by about 15 to 40%, depending on the
  platform.


Psycopg 3.3.8
^^^^^^^^^^^^^

- Revert the use of ``/etc/ssl`` as SSL directory in the binary packages on
  Linux and macOS: it caused the system ``openssl.cnf`` to be loaded, which
  could break connections, for instance on FIPS-enabled systems
  (:ticket:`#1476`).
- Fix the size of the binary packages on Linux x86_64, increased in 3.3.7 by
  padding of the bundled libraries (:ticket:`#1477`).


Psycopg 3.3.7
^^^^^^^^^^^^^

- Fix segfault fetching arrays of strings or timestamps after closing the
  connection (:ticket:`#1428`).
- Fix `~Connection.cancel_safe()` failing if the cancel connection is not
  ready immediately, for instance on a slow network (:ticket:`#1440`).
- Fix reference cycles created by adapting recursive types, which kept data in
  memory until the next garbage collection (:tickets:`#1443, #1462`).
- Fix loading intervals with a very large number of hours in text format,
  which could lose microseconds (:ticket:`#1446`).
- Fix leak of adapters calling `~psycopg.types.composite.register_composite()`
  repeatedly without custom `!make_object` or `!make_sequence` functions
  (:ticket:`#1449`).
- Roll back the transaction if entering a `~Connection.transaction()` block is
  interrupted, for instance by a task cancellation (:ticket:`#1451`).
- Quote array elements with Unicode white space, which CockroachDB would
  otherwise strip from strings (`cockroach#176211`__, :ticket:`#1465`).
- Set the system SSL root certificate directory to ``/etc/ssl`` in the binary
  packages on Linux and macOS.

.. __: https://github.com/cockroachdb/cockroach/issues/176211


Psycopg 3.3.6
^^^^^^^^^^^^^

- Add support for Python 3.15 (:ticket:`#1245`).
- Improve performance of async queries by reducing the overhead of the
  `!wait_async()` function (:ticket:`#1331`).
- Don't wait forever for a query to terminate after interrupting it, for
  instance if the server is unresponsive. The fix requires libpq 17 or newer
  (:ticket:`#1371`).
- Cancel a running query upon receiving `!SystemExit` (:ticket:`#1384`).
- Report `!None` instead of ``65535`` as the `Column.precision` of an
  :sql:`interval` column declared with a fields restriction and no explicit
  precision, such as :sql:`interval day to second` (:ticket:`#1397`).
- Fix dumping of nested subclasses of lists as arrays (:ticket:`#1398`).
- Discard prepared statements upon :sql:`DEALLOCATE ALL` (:ticket:`#1408`).
- Better guards when dumping large Python `!int` to binary numeric
  (:ticket:`#1414`).


Psycopg 3.3.5
^^^^^^^^^^^^^

- Discard prepared statements upon :sql:`ALTER *` or `DISCARD *`
  (:ticket:`#1307`).
- Fix `!ProgrammingError` when dumping non-`!None` values with
  no `!NoneType` dumper registered in the Python package
  (:ticket:`#1325`).
- Fix `!wait_selector` wait function to not raise `!KeyError`
  (:ticket:`#1327`).
- Fix `!DataError` messages leaking the literal ``{...}`` placeholder instead
  of the offending value when loading a pre-year-1 :sql:`timestamp` or a
  malformed binary :sql:`jsonb` value (:ticket:`#1372`).
- Raise `!DataError` instead of `!ValueError` when `~psycopg.rows.namedtuple_row`
  receives duplicate column names (:ticket:`#1348`).
- Raise `!DataError` on inconsistent copy data (:tickets:`#1359, #1360`).
- Handle client encoding aliases (:ticket:`#1363`).
- Fix building the C package with Cython 3.3.


Psycopg 3.3.4
^^^^^^^^^^^^^

- Fix possible spurious connection timeout on systems with very long uptimes
  in the C package (:ticket:`#1280`).
- Fix client-side adaptation of enums whose names require quotes
  (:ticket:`#1298`).
- Consistently populate `~Cursor.statusmessage` after `~Cursor.executemany()`
  (:ticket:`#1302`).


Psycopg 3.3.3
^^^^^^^^^^^^^

- Retain `Error.pgconn` when raising a single exception for multiple connection
  attempt errors (:ticket:`#1246`).
- Return a proper error when the server sends ``ErrorResponse`` for a
  ``Sync`` after a ``Parse`` (:ticket:`#1260`).


Psycopg 3.3.2
^^^^^^^^^^^^^

Fix race condition in adapters at startup (:ticket:`#1230`).


Psycopg 3.3.1
^^^^^^^^^^^^^

Fix iteration on server-side cursors (:ticket:`#1226`).


Psycopg 3.3.0
-------------

.. rubric:: New top-level features

- Add :ref:`template strings queries <template-strings>` (:ticket:`#1054`).
- More flexible :ref:`composite adaptation<adapt-composite>`: it is now possible
  to adapt Python objects to PostgreSQL composites and back even if they are not
  sequences or if they take keyword arguments (:ticket:`#932`, :ticket:`#1202`).
- Cursors are now iterators_, not just iterables_. This means you can call
  `next`\ ``(cur)`` or `anext`\ ``(cur)``, which is useful as a :ref:`type-safe
  expression <typing-fetchone>` (:ticket:`#1064`).
- Add `Cursor.set_result()` and `Cursor.results()` to move across the result
  sets of queries executed through `~Cursor.executemany()` or
  `~Cursor.execute()` with multiple statements (:tickets:`#1080, #1170`).
- Add :ref:`transaction-status` to report the status during and after a
  `~Connection.transaction()` block (:ticket:`#969`).
- Allow changing loaders using `~adapt.AdaptersMap.register_loader()` on
  `Cursor.adapters` after a query result has already been returned
  (:ticket:`#884`).

.. rubric:: New libpq wrapper features

- Add `pq.PGconn.used_gssapi` attribute and `Capabilities.has_used_gssapi()`
  function (:ticket:`#1138`).
- Add `ConnectionInfo.full_protocol_version` attribute,
  `Capabilities.has_full_protocol_version()` function (:ticket:`#1079`).

.. rubric:: Other changes

- Change the default gssencmode_ to ``disable`` in the binary package
  (:ticket:`#1136`).

  .. warning::

    Please explicitly set the gssencmode_ connection parameter or the
    ``PGGSSENCMODE`` environment variable to interact reliably with the
    GSSAPI.

- Drop support for Python 3.8 (:ticket:`#976`) and 3.9 (:ticket:`#1056`).

.. _iterators: https://docs.python.org/3/glossary.html#term-iterator
.. _iterables: https://docs.python.org/3/glossary.html#term-iterable


Psycopg 3.2.13
^^^^^^^^^^^^^^

- Show the host name in the error message if name resolution fails
  (:ticket:`#1205`).
- Fix `Cursor.copy()` and `AsyncCursor.copy()` to hold the connection lock
  for the entire operation, preventing concurrent access issues (:ticket:`#1210`).
- Fix GSSAPI check with the C package built with libpq < v16
  (:ticket:`#1216`).


Psycopg 3.2.12
^^^^^^^^^^^^^^

- Allow copy to pass different types per column, as long as the database can
  convert them. Regression introduced in 3.2.11 (:ticket:`#1192`).


Psycopg 3.2.11
^^^^^^^^^^^^^^

- Fix spurious readiness flags in some of the wait functions (:ticket:`#1141`).
- Fix high CPU usage using the ``wait_c`` function on Windows (:ticket:`#645`).
- Fix bad data on error in binary copy (:ticket:`#1147`).
- Respect `Copy.set_types()` in TEXT copy in the C package, consistently with
  the Python package (:ticket:`#1153`).
- Don't raise a warning, and don't leak resources, if a builtin function is
  used as JSON dumper/loader function (:ticket:`#1165`).
- Improve performance of Python conversion on results loading (:ticket:`#1155`).


.. _psycopg-3.2.10:

Psycopg 3.2.10
^^^^^^^^^^^^^^

- Fix `!TypeError` shadowing `~asyncio.CancelledError` upon task cancellation
  during pipeline execution (:ticket:`#1005`).
- Fix memory leak when lambda/local functions are used as an argument to
  `~.psycopg.types.json.set_json_dumps()`, `~.psycopg.types.json.set_json_loads()`
  (:ticket:`#1108`).
- Fix coordination of `~Cursor.executemany()` with other concurrent operations
  on other cursors (:ticket:`#1130`).
- Fix leak receiving notifications if the `~Connection.notifies()` generator
  is not called (:ticket:`#1091`).

  .. warning::

    This bugfix required the introduction of a change in :ref:`notifies
    reception <async-notify>` behaviour.

    If a notification is received when a handler is registered via
    `~Connection.add_notify_handler()` and the `~Connection.notifies()`
    generator is not running, the notification will not be yielded by the
    generator. This is a behaviour similar to before `Psycopg 3.2.4`_, but
    *notifications are not lost if no handler is registered*.

    Using both the generator and handlers to receive notifications on the same
    connection is therefore deprecated and will now generate a runtime
    warning.

- Add support for Python 3.14 (:ticket:`#1053`).
- Fix `psycopg_binary.__version__`.
- Raise a warning if a GSSAPI connection is obtained using the
  ``gssencmode=prefer`` libpq default (see :ticket:`#1136`).

  .. warning::

    In a future Psycopg version the default in the binary package will be
    changed to ``disable``. If you need to interact with the GSSAPI reliably
    you should explicitly set the gssencmode_ parameter in the connection
    string or the ``PGGSSENCMODE`` environment variable to ``prefer`` or
    ``require``.

.. _gssencmode: https://www.postgresql.org/docs/current/libpq-connect.html#LIBPQ-CONNECT-GSSENCMODE


Psycopg 3.2.9
^^^^^^^^^^^^^

- Revert the libpq included in the binary packages from conda forge to vcpkg
  because of GSS connection crashes (:ticket:`#1088`).


Psycopg 3.2.8
^^^^^^^^^^^^^

- Fix `DateFromTicks` and `TimeFromTicks` return values to return a date and a
  time in the UTC timezone rather than in the local timezone. For
  consistency, fix `TimestampFromTicks` to return a datetime in UTC rather than
  in the local timezone (:ticket:`#1058`).
- Fix `~Cursor.rownumber` after using `~AsyncServerCursor.scroll()` on
  `AsyncServerCursor` (:ticket:`#1066`).
- Fix interval parsing with days or other parts and negative time in the C
  module (:ticket:`#1071`).
- Don't process further connection attempts after Ctrl-C (:ticket:`#1077`).
- Fix cursors to correctly iterate over rows even if their row factory
  returns `None` (:ticket:`#1073`).
- Fix `ConnectionInfo.port` when the port is specified as an empty string
  (:ticket:`#1078`).
- Report the error messages of all the attempts in the exception raised for
  a connection failure (:ticket:`#1069`).
- Improve logging on connection (:ticket:`#1085`).
- Add support for PostgreSQL 18 libpq (:ticket:`#1082`).


Psycopg 3.2.7
^^^^^^^^^^^^^

- Add SRID support to shapely dumpers/loaders (:ticket:`#1028`).
- Add support for binary hstore (:ticket:`#1030`).


Psycopg 3.2.6
^^^^^^^^^^^^^

- Fix connection semantics when using ``target_session_attrs=prefer-standby``
  (:ticket:`#1021`).


Psycopg 3.2.5
^^^^^^^^^^^^^

- 3x faster UUID loading in the C package
  (:tickets:`#447, #998`).


.. _psycopg-3.2.4:

Psycopg 3.2.4
^^^^^^^^^^^^^

- Don't lose notifies received whilst the `~Connection.notifies()` iterator
  is not running (:ticket:`#962`).

  .. warning::

    If you were using notifications to bridge the time between issuing a LISTEN
    on a channel and starting the iterator you might receive duplicate
    notifications.

- Make sure that the notifies callback is called during the use of the
  `~Connection.notifies()` generator (:ticket:`#972`).
- Raise the correct error returned by the database (such as `!AdminShutdown`
  or `!IdleInTransactionSessionTimeout`) instead of a generic
  `OperationalError` when a server error causes a client disconnection
  (:ticket:`#988`).
- Build macOS dependencies from sources instead of using the Homebrew
  versions in order to avoid problems with ``MACOSX_DEPLOYMENT_TARGET``
  (:ticket:`#858`).
- Bump libpq to 17.2 in Linux and macOS binary packages.
- Bump libpq to 16.4 in Windows binary packages, using the `vcpkg library`__
  (:ticket:`#966`).

.. __: https://vcpkg.io/en/package/libpq


Psycopg 3.2.3
^^^^^^^^^^^^^

- Release binary packages including PostgreSQL 17 libpq (:ticket:`#852`).


Psycopg 3.2.2
^^^^^^^^^^^^^

- Drop `!TypeDef` specifications as string from public modules, as they cannot
  be composed by users as `!typing` objects previously could (:ticket:`#860`).
- Release Python 3.13 binary packages.


Psycopg 3.2.1
^^^^^^^^^^^^^

- Fix packaging metadata breaking ``[c]``, ``[binary]`` dependencies
  (:ticket:`#853`).


Psycopg 3.2
-----------

.. rubric:: New top-level features

- Add support for integer, floating point, boolean `NumPy scalar types`__
  (:ticket:`#332`).
- Add `!timeout` and `!stop_after` parameters to `Connection.notifies()`
  (:ticket:`340`).
- Allow dumpers to return `!None`, to be converted to NULL (:ticket:`#377`).
- Add :ref:`raw-query-cursors` to execute queries using placeholders in
  PostgreSQL format (`$1`, `$2`...) (:tickets:`#560, #839`).
- Add `capabilities` object to :ref:`inspect the libpq capabilities
  <capabilities>` (:ticket:`#772`).
- Add `~rows.scalar_row` to return scalar values from a query (:ticket:`#723`).
- Add `~Connection.cancel_safe()` for encrypted and non-blocking cancellation
  when using libpq v17. Use this method internally to implement
  `!KeyboardInterrupt` and `~cursor.copy` termination (:ticket:`#754`).
- The `!context` parameter of `sql` objects `~sql.Composable.as_string()` and
  `~sql.Composable.as_bytes()` methods is now optional (:ticket:`#716`).
- Add `~Connection.set_autocommit()` on sync connections, and similar
  transaction control methods available on the async connections.
- Add a `size` parameter to `~Cursor.stream()` to enable results retrieval in
  chunks instead of row-by-row (:ticket:`#794`).

.. rubric:: New libpq wrapper features

- Add support for libpq functions to close prepared statements and portals
  introduced in libpq v17 (:ticket:`#603`).
- Add support for libpq encrypted and non-blocking query cancellation
  functions introduced in libpq v17 (:ticket:`#754`).
- Add support for the libpq function to retrieve results in chunks introduced
  in libpq v17 (:ticket:`#793`).
- Add support for the libpq function to change role passwords introduced
  in libpq v17 (:ticket:`#818`).

.. rubric:: Other changes

- Drop support for Python 3.7.
- Prepared statements are now :ref:`compatible with PgBouncer <pgbouncer>`
  (:ticket:`#589`).
- Disable receiving more than one result on the same cursor in pipeline mode,
  to iterate through `~Cursor.nextset()`. The behaviour was different than
  in non-pipeline mode and not totally reliable (:ticket:`#604`).
  The `Cursor` now only preserves the result set of the last
  `~Cursor.execute()`, consistently with non-pipeline mode.

.. __: https://numpy.org/doc/stable/reference/arrays.scalars.html#built-in-scalar-types


Psycopg 3.1.20
^^^^^^^^^^^^^^

- Use the simple query protocol to execute COMMIT/ROLLBACK when possible.
  This should make querying the PgBouncer admin database easier
  (:ticket:`#820`).
- Avoid unneeded escaping checks and memory over-allocation in text copy
  (:ticket:`#829`).
- Bundle binary package with OpenSSL 3.3.x (:ticket:`#847`).
- Drop macOS ARM64 binary packages for macOS versions before 14.0 and Python
  before 3.10 (not by our choice but because of the lack of available CI
  runners; :ticket:`#858`)


Psycopg 3.1.19
^^^^^^^^^^^^^^

- Fix unaligned access undefined behaviour in the C package (:ticket:`#734`).
- Fix excessive stripping of error message prefixes (:ticket:`#752`).
- Allow specifying the ``connect_timeout`` connection parameter as a float
  (:ticket:`#796`).
- Improve COPY performance on macOS (:ticket:`#745`).


Psycopg 3.1.18
^^^^^^^^^^^^^^

- Fix possible deadlock on pipeline exit (:ticket:`#685`).
- Fix overflow loading large intervals in the C package (:ticket:`#719`).
- Fix compatibility with musl libc distributions affected by `CPython issue
  #65821`__ (:ticket:`#725`).

.. __: https://github.com/python/cpython/issues/65821


Psycopg 3.1.17
^^^^^^^^^^^^^^

- Fix multiple connection attempts when a host name resolves to multiple
  IP addresses (:ticket:`#699`).
- Use `typing.Self` as a more correct return value annotation of context
  managers and other self-returning methods (see :ticket:`#708`).


Psycopg 3.1.16
^^^^^^^^^^^^^^

- Fix empty ports handling in async multiple connection attempts
  (:ticket:`#703`).


Psycopg 3.1.15
^^^^^^^^^^^^^^

- Fix use of ``service`` in connection string (regression in 3.1.13,
  :ticket:`#694`).
- Fix async connection to hosts resolving to multiple IP addresses (regression
  in 3.1.13, :ticket:`#695`).
- Respect the :envvar:`PGCONNECT_TIMEOUT` environment variable to determine
  the connection timeout.


Psycopg 3.1.14
^^^^^^^^^^^^^^

- Fix :ref:`interaction with gevent <gevent>` (:ticket:`#527`).
- Add support for PyPy (:ticket:`#686`).

.. _gevent: https://www.gevent.org/


Psycopg 3.1.13
^^^^^^^^^^^^^^

- Raise `DataError` instead of whatever internal failure trying to dump a
  `~datetime.time` object with a `!tzinfo` specified as
  `~zoneinfo.ZoneInfo` (ambiguous offset, see :ticket:`#652`).
- Handle EINTR on signals gracefully instead of raising `InterruptedError`,
  consistently with the :pep:`475` guideline (:ticket:`#667`).
- Fix support for connection strings with multiple hosts/ports and for the
  ``load_balance_hosts`` connection parameter (:ticket:`#674`).
- Fix memory leak receiving notifications in the Python package
  (:ticket:`#679`).


Psycopg 3.1.12
^^^^^^^^^^^^^^

- Fix possible hanging if a connection is closed while querying (:ticket:`#608`).
- Fix memory leak when `~register_*()` functions are called repeatedly
  (:ticket:`#647`).
- Release Python 3.12 binary packages.


Psycopg 3.1.11
^^^^^^^^^^^^^^

- Avoid caching the parsing results of large queries to avoid excessive memory
  usage (:ticket:`#628`).
- Fix integer overflow in the C/binary packages with OID > 2^31
  (:ticket:`#630`).
- Fix loading of intervals with days and months or years (:ticket:`#643`).
- Work around excessive CPU usage on Windows (reported in :ticket:`#645`).
- Fix building on Solaris and derivatives (:ticket:`#632`).
- Fix possible lack of critical section guard in async
  `~AsyncCursor.executemany()`.
- Fix missing pipeline fetch in async `~AsyncCursor.scroll()`.
- Build binary packages with libpq 15.4, which allows group-readable
  permissions on the SSL certificate on the client (:ticket:`#528`).


Psycopg 3.1.10
^^^^^^^^^^^^^^

- Allow JSON dumpers to dump `bytes` directly instead of `str`,
  for better compatibility with libraries like orjson and msgspec
  (:ticket:`#569`)
- Fix prepared statement cache validation when exiting pipeline mode (or
  `~Cursor.executemany()`) if an error occurred within the pipeline
  (:ticket:`#585`).
- Fix `connect()` to avoid "leaking" an open `~pq.PGconn` attached to the
  `OperationalError` if the connection fails. `Error.pgconn` is now a
  shallow copy of the real libpq connection, and the latter is closed before
  the exception propagates (:ticket:`#565`).
- Fix possible (ignored) exception on object deletion (:ticket:`#591`).
- Don't clobber a Python exception raised during COPY FROM with the resulting
  `!QueryCanceled` raised as a consequence (:ticket:`#593`).
- Fix resetting `Connection.read_only` and `~Connection.deferrable` to their
  default value using `!None` (:ticket:`#612`).
- Add support for Python 3.12.


Psycopg 3.1.9
^^^^^^^^^^^^^

- Fix `~psycopg.types.TypeInfo.fetch()` using a connection in `!sql_ascii` encoding
  (:ticket:`#503`).
- Fix "filedescriptor out of range" using a large number of open files
  in the Python package (:ticket:`#532`).
- Allow JSON dumpers to be registered on `!dict` or any other object, as was
  possible in psycopg2 (:ticket:`#541`).
- Fix canceling running queries on process interruption in async connections
  (:ticket:`#543`).
- Fix loading ROW values with different types in the same query using the
  binary protocol (:ticket:`#545`).
- Fix dumping recursive composite types (:ticket:`#547`).


Psycopg 3.1.8
^^^^^^^^^^^^^

- Don't pollute server logs when types looked for by `~psycopg.types.TypeInfo.fetch()`
  are not found (:ticket:`#473`).
- Set `Cursor.rowcount` to the number of rows of each result set from
  `~Cursor.executemany()` when called with `!returning=True` (:ticket:`#479`).
- Fix `~psycopg.types.TypeInfo.fetch()` when used with `ClientCursor` (:ticket:`#484`).


Psycopg 3.1.7
^^^^^^^^^^^^^

- Fix server-side cursors using row factories (:ticket:`#464`).


Psycopg 3.1.6
^^^^^^^^^^^^^

- Fix `cursor.copy()` with cursors using row factories (:ticket:`#460`).


Psycopg 3.1.5
^^^^^^^^^^^^^

- Fix array loading slowness compared to psycopg2 (:ticket:`#359`).
- Improve performance around network communication (:ticket:`#414`).
- Return `!bytes` instead of `!memoryview` from `pq.Encoding` methods
  (:ticket:`#422`).
- Fix `Cursor.rownumber` to return `!None` when the result has no row to fetch
  (:ticket:`#437`).
- Avoid error in Pyright caused by aliasing `!TypeAlias` (:ticket:`#439`).
- Fix `Copy.set_types()` used with `varchar` and `name` types (:ticket:`#452`).
- Improve performance using :ref:`row-factories` (:ticket:`#457`).


Psycopg 3.1.4
^^^^^^^^^^^^^

- Include :ref:`error classes <sqlstate-exceptions>` defined in PostgreSQL 15.
- Add support for Python 3.11 (:ticket:`#305`).
- Build binary packages with libpq from PostgreSQL 15.0.


Psycopg 3.1.3
^^^^^^^^^^^^^

- Restore the state of the connection if `Cursor.stream()` is terminated
  prematurely (:ticket:`#382`).
- Fix regression introduced in 3.1 with different named tuples mangling rules
  for non-ascii attribute names (:ticket:`#386`).
- Fix handling of queries with escaped percent signs (``%%``) in `ClientCursor`
  (:ticket:`#399`).
- Fix possible duplicated BEGIN statements emitted in pipeline mode
  (:ticket:`#401`).


Psycopg 3.1.2
^^^^^^^^^^^^^

- Fix handling of certain invalid time zones causing problems on Windows
  (:ticket:`#371`).
- Fix segfault occurring when a loader fails initialization (:ticket:`#372`).
- Fix invalid SAVEPOINT issued when entering `Connection.transaction()` within
  a pipeline using an implicit transaction (:ticket:`#374`).
- Fix queries with repeated named parameters in `ClientCursor` (:ticket:`#378`).
- Distribute macOS arm64 (Apple M1) binary packages (:ticket:`#344`).


Psycopg 3.1.1
^^^^^^^^^^^^^

- Work around broken Homebrew installation of the libpq in a non-standard path
  (:ticket:`#364`)
- Fix possible "unrecognized service" error in async connection when no port
  is specified (:ticket:`#366`).


Psycopg 3.1
-----------

- Add :ref:`Pipeline mode <pipeline-mode>` (:ticket:`#74`).
- Add :ref:`client-side-binding-cursors` (:ticket:`#101`).
- Add `CockroachDB <https://www.cockroachlabs.com/>`__ support in `psycopg.crdb`
  (:ticket:`#313`).
- Add :ref:`Two-Phase Commit <two-phase-commit>` support (:ticket:`#72`).
- Add :ref:`adapt-enum` (:ticket:`#274`).
- Add ``returning`` parameter to `~Cursor.executemany()` to retrieve query
  results (:ticket:`#164`).
- `~Cursor.executemany()` performance improved by using batch mode internally
  (:ticket:`#145`).
- Add parameters to `~Cursor.copy()`.
- Add :ref:`COPY Writer objects <copy-writers>`.
- Resolve domain names asynchronously in `AsyncConnection.connect()`
  (:ticket:`#259`).
- Add `pq.PGconn.trace()` and related trace functions (:ticket:`#167`).
- Add ``prepare_threshold`` parameter to `Connection` init (:ticket:`#200`).
- Add ``cursor_factory`` parameter to `Connection` init.
- Add `Error.pgconn` and `Error.pgresult` attributes (:ticket:`#242`).
- Restrict queries to be `~typing.LiteralString` as per :pep:`675`
  (:ticket:`#323`).
- Add explicit type cast to values converted by `sql.Literal` (:ticket:`#205`).
- Drop support for Python 3.6.


Psycopg 3.0.17
^^^^^^^^^^^^^^

- Fix segfaults on fork on some Linux systems using the Python package
  (:ticket:`#300`).
- Load bytea as bytes, not memoryview, using the Python package.


Psycopg 3.0.16
^^^^^^^^^^^^^^

- Fix missing `~Cursor.rowcount` after SHOW (:ticket:`#343`).
- Add scripts to build macOS arm64 packages (:ticket:`#162`).


Psycopg 3.0.15
^^^^^^^^^^^^^^

- Fix wrong escaping of unprintable chars in COPY (nonetheless correctly
  interpreted by PostgreSQL).
- Restore the connection to a usable state after an error in
  `~Cursor.stream()`.
- Raise `DataError` instead of `OverflowError` loading binary intervals
  out-of-range.
- Distribute ``manylinux2014`` wheel packages (:ticket:`#124`).


Psycopg 3.0.14
^^^^^^^^^^^^^^

- Raise `DataError` dumping arrays of mixed types (:ticket:`#301`).
- Fix handling of incorrect server results, with blank sqlstate (:ticket:`#303`).
- Fix bad Float4 conversion on ppc64le/musllinux (:ticket:`#304`).


Psycopg 3.0.13
^^^^^^^^^^^^^^

- Fix `Cursor.stream()` slowness (:ticket:`#286`).
- Fix oid for lists of integers, which might cause the server to choose
  bad plans (:ticket:`#293`).
- Make `Connection.cancel()` on a closed connection a no-op instead of an
  error.


Psycopg 3.0.12
^^^^^^^^^^^^^^

- Allow `bytearray`/`memoryview` data too as `Copy.write()` input
  (:ticket:`#254`).
- Fix dumping `~enum.IntEnum` in text mode in the Python package.


Psycopg 3.0.11
^^^^^^^^^^^^^^

- Fix `DataError` loading arrays with dimensions information (:ticket:`#253`).
- Fix hanging during COPY in case of memory error (:ticket:`#255`).
- Fix error propagation from COPY worker thread (mentioned in :ticket:`#255`).


Psycopg 3.0.10
^^^^^^^^^^^^^^

- Leave the connection in a working state after interrupting a query with
  Ctrl-C
  (:ticket:`#231`).
- Fix `Cursor.description` after a COPY ... TO STDOUT operation
  (:ticket:`#235`).
- Fix building on FreeBSD and likely other BSD flavours (:ticket:`#241`).


Psycopg 3.0.9
^^^^^^^^^^^^^

- Set `Error.sqlstate` when an unknown code is received (:ticket:`#225`).
- Add the `!tzdata` package as a dependency on Windows in order to handle time
  zones (:ticket:`#223`).


Psycopg 3.0.8
^^^^^^^^^^^^^

- Decode connection errors in the ``client_encoding`` specified in the
  connection string, if available (:ticket:`#194`).
- Fix possible warnings on object deletion on interpreter shutdown
  (:ticket:`#198`).
- Don't leave connections in ACTIVE state after an error during COPY ... TO
  STDOUT (:ticket:`#203`).


Psycopg 3.0.7
^^^^^^^^^^^^^

- Fix crash in `~Cursor.executemany()` with no input sequence
  (:ticket:`#179`).
- Fix wrong `~Cursor.rowcount` after an `~Cursor.executemany()` returning no
  rows (:ticket:`#178`).


Psycopg 3.0.6
^^^^^^^^^^^^^

- Allow using `Cursor.description` if the connection is closed
  (:ticket:`#172`).
- Don't raise exceptions on `ServerCursor.close()` if the connection is closed
  (:ticket:`#173`).
- Fail on `Connection.cursor()` if the connection is closed (:ticket:`#174`).
- Raise `ProgrammingError` if out-of-order exit from transaction contexts is
  detected (:tickets:`#176, #177`).
- Add `!CHECK_STANDBY` value to `~pq.ConnStatus` enum.


Psycopg 3.0.5
^^^^^^^^^^^^^

- Fix possible "Too many open files" OS error, reported on macOS but possible
  on other platforms too (:ticket:`#158`).
- Don't clobber exceptions if a transaction block exits with an error and
  rollback fails (:ticket:`#165`).


Psycopg 3.0.4
^^^^^^^^^^^^^

- Allow using the module with strict string comparison (:ticket:`#147`).
- Fix segfault on Python 3.6 running in ``-W error`` mode, related to
  `!backport.zoneinfo` `ticket #109
  <https://github.com/pganssle/zoneinfo/issues/109>`__.
- Build binary package with libpq versions not affected by `CVE-2021-23222
  <https://www.postgresql.org/support/security/CVE-2021-23222/>`__
  (:ticket:`#149`).


Psycopg 3.0.3
^^^^^^^^^^^^^

- Release musllinux binary packages, compatible with Alpine Linux
  (:ticket:`#141`).
- Reduce size of binary package by stripping debug symbols (:ticket:`#142`).
- Include typing information in the `!psycopg_binary` package.


Psycopg 3.0.2
^^^^^^^^^^^^^

- Fix type hint for `sql.SQL.join()` (:ticket:`#127`).
- Fix type hint for `Connection.notifies()` (:ticket:`#128`).
- Fix call to `MultiRange.__setitem__()` with a non-iterable value and a
  slice, now raising a `TypeError` (:ticket:`#129`).
- Fix server-side cursor methods not being disabled after close()
  (:ticket:`#125`).


Psycopg 3.0.1
^^^^^^^^^^^^^

- Fix use of the wrong dumper reusing cursors with the same query but different
  parameter types (:ticket:`#112`).


Psycopg 3.0
-----------

First stable release. Changed from 3.0b1:

- Add :ref:`adapt-shapely` (:ticket:`#80`).
- Add :ref:`adapt-multirange` (:ticket:`#75`).
- Add `pq.__build_version__` constant.
- Don't use the extended protocol with COPY (:tickets:`#78, #82`).
- Add ``context`` parameter to `~Connection.connect()` (:ticket:`#83`).
- Fix selection of dumper by oid after `~Copy.set_types()`.
- Drop `!Connection.client_encoding`. Use `ConnectionInfo.encoding` to read
  it, and a :sql:`SET` statement to change it.
- Add binary packages for Python 3.10 (:ticket:`#103`).


Psycopg 3.0b1
^^^^^^^^^^^^^

- First public release on PyPI.
