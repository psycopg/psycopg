.. currentmodule:: psycopg_pool

.. index::
    single: Release notes
    single: News

``psycopg_pool`` release notes
==============================

Future releases
---------------

psycopg_pool 3.4.0 (unreleased)
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

- Add `~ConnectionPool.dedicated_connection()` method to obtain a connection
  configured like the pool's but not managed by it (:ticket:`#1244`).


psycopg_pool 3.3.5 (unreleased)
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

- Fix `~ConnectionPool.getconn()` waiting until timeout, instead of raising
  `PoolClosed` immediately, if the pool is closed at the same time by another
  thread or task (from :ticket:`#1095`).


Current release
---------------

psycopg_pool 3.3.4
^^^^^^^^^^^^^^^^^^

- Invoke the `!reconnect_failed` callback in `NullConnectionPool`, where it was
  accepted but never called (:ticket:`#1424`).
- Fix the count of connections in `NullConnectionPool` becoming negative
  after a failed `~NullConnectionPool.wait()`.
- Don't grow the pool when calling `~ConnectionPool.check()` (:ticket:`#1434`).
- Remove clients from the waiting queue as soon as they time out or are
  cancelled; they could cause spurious `TooManyRequests` errors
  (:ticket:`#1452`).
- Don't swallow cancellation in `~ConnectionPool.check()` and don't lose
  connections if it is interrupted (:ticket:`#1466`).
- Allow calling `~ConnectionPool.wait()` again after cancellation or interruption,
  in both regular and null pools (:ticket:`#1475`).
- Don't create more connections than needed when increasing `!min_size` with
  `~ConnectionPool.resize()` (:ticket:`#1488`).
- Don't swallow a cancellation received by a pool worker, which would leave
  `asyncio.run()` waiting for it forever (:ticket:`#1502`).
- Fix pool stats losing updates in multithreaded programs, especially on
  free-threaded Python (:ticket:`#1512`).
- Don't swallow the cancellation of a task returning to the pool a connection
  in a transaction (:ticket:`#1533`).
- Close the connections returned to the pool exceeding a `!max_size` reduced
  by `~ConnectionPool.resize()`; the pool could stay above `!max_size`
  indefinitely if busy (:ticket:`#1542`).


psycopg_pool 3.3.3
^^^^^^^^^^^^^^^^^^

- Fix sync pool workers terminating after 24 hours with no task to run
  (:ticket:`#1419`).


psycopg_pool 3.3.2
^^^^^^^^^^^^^^^^^^

- Propagate cancellation and other base exceptions raised in connection check
  (:ticket:`#1401`).


psycopg_pool 3.3.1
^^^^^^^^^^^^^^^^^^

- Fix residual race condition catching `~asyncio.CancelledError` on connection
  (:ticket:`#1275`).
- Fix race condition constructing the lock that makes sync
  `~ConnectionPool.open()` thread-safe (:ticket:`#1300`).


psycopg_pool 3.3.0
------------------

- Add `~ConnectionPool.drain()` method (:ticket:`#1215`).
- Allow the `!conninfo` and `!kwargs` `ConnectionPool` parameters to be callable
  to allow updating connection parameters (:ticket:`#851`).
- Add `!close_returns` `ConnectionPool` parameter for :ref:`integration with
  SQLAlchemy <pool-sqlalchemy>` (:ticket:`#1046`).


psycopg_pool 3.2.8
^^^^^^^^^^^^^^^^^^

- Don't lose connections if a `~asyncio.CancelledError` is raised on check,
  rollback, or other events (:tickets:`#1123, #1208`).


psycopg_pool 3.2.7
^^^^^^^^^^^^^^^^^^

- Fix infinite loop with connections modified to return on close
  (:ticket:`#1124`).
- Fix requesting too many connections when closing a connection fails and is
  retried (:ticket:`#1176`).


psycopg_pool 3.2.6
^^^^^^^^^^^^^^^^^^

- Reset the transaction status of connections failing the check
  (:ticket:`#1014`).


psycopg_pool 3.2.5
^^^^^^^^^^^^^^^^^^

- Fix spurious warning logging on pool shrinking (:ticket:`#1001`).


psycopg_pool 3.2.4
^^^^^^^^^^^^^^^^^^

- Add a hint to the warning printed if threads fail to stop during
  ``__del__``, which has been reported to happen during interpreter shutdown
  on Python 3.13 (see :ticket:`#954`).


psycopg_pool 3.2.3
^^^^^^^^^^^^^^^^^^

- Add metadata to declare compatibility with Python 3.13.


psycopg_pool 3.2.2
^^^^^^^^^^^^^^^^^^

- Raise a `RuntimeWarning` instead of a `DeprecationWarning` if an async pool
  is open in the constructor.
- Fix connections possibly left in the pool after closing (:ticket:`#784`).
- Use an empty query instead of ``SELECT 1`` to check connections
  (:ticket:`#790`).


psycopg_pool 3.2.1
^^^^^^^^^^^^^^^^^^

- Respect the `!timeout` parameter on `~ConnectionPool.connection()` when
  `!check` fails. Also avoid a busy-loop of checking; separate check attempts
  using an exponential backoff (:ticket:`#709`).
- Use `typing.Self` as a more correct return value annotation of context
  managers and other self-returning methods (see :ticket:`#708`).


psycopg_pool 3.2.0
------------------

- Add support for async `!reconnect_failed` callbacks in `AsyncConnectionPool`
  (:ticket:`#520`).
- Add `!check` parameter to the pool constructor and
  `~ConnectionPool.check_connection()` method (:ticket:`#656`).
- Make connection pool classes generic on the connection type (:ticket:`#559`).
- Raise a warning if sync pools rely on an implicit `!open=True` and the
  pool context is not used. In the future the default will become `!False`
  (:ticket:`#659`).
- Raise a warning if async pools are opened in the constructor. In the future
  it will become an error (:ticket:`#659`).


psycopg_pool 3.1.9
^^^^^^^^^^^^^^^^^^

- Fix the return type annotation of `!NullConnectionPool.__enter__()`
  (:ticket:`#540`).


psycopg_pool 3.1.8
^^^^^^^^^^^^^^^^^^

- Enforce connections' ``max_lifetime`` on `~ConnectionPool.check()`
  (:ticket:`#482`).


psycopg_pool 3.1.7
^^^^^^^^^^^^^^^^^^

- Fix handling of tasks cancelled while waiting in async pool queue
  (:ticket:`#503`).


psycopg_pool 3.1.6
^^^^^^^^^^^^^^^^^^

- Declare all parameters in pool constructors, instead of using `!**kwargs`
  (:ticket:`#493`).


psycopg_pool 3.1.5
^^^^^^^^^^^^^^^^^^

- Make sure that `!ConnectionPool.check()` refills an empty pool
  (:ticket:`#438`).
- Avoid error in Pyright caused by aliasing `!TypeAlias` (:ticket:`#439`).


psycopg_pool 3.1.4
^^^^^^^^^^^^^^^^^^

- Fix async pool exhausting connections if the pool is created
  before the event loop is started (:ticket:`#219`).


psycopg_pool 3.1.3
^^^^^^^^^^^^^^^^^^

- Add support for Python 3.11 (:ticket:`#305`).


psycopg_pool 3.1.2
^^^^^^^^^^^^^^^^^^

- Fix possible failure to reconnect after losing the connection to the server
  (:ticket:`#370`).


psycopg_pool 3.1.1
^^^^^^^^^^^^^^^^^^

- Fix race condition on pool creation which might result in the pool not
  filling (:ticket:`#230`).


psycopg_pool 3.1.0
------------------

- Add :ref:`null-pool` (:ticket:`#148`).
- Add `ConnectionPool.open()` and `!open` parameter to the pool constructor
  (:ticket:`#151`).
- Drop support for Python 3.6.


psycopg_pool 3.0.3
^^^^^^^^^^^^^^^^^^

- Raise `!ValueError` if `ConnectionPool` `!min_size` and `!max_size` are both
  set to 0 (instead of hanging).
- Raise `PoolClosed` when calling `~ConnectionPool.wait()` on a closed pool.


psycopg_pool 3.0.2
^^^^^^^^^^^^^^^^^^

- Remove dependency on the internal `!psycopg._compat` module.


psycopg_pool 3.0.1
^^^^^^^^^^^^^^^^^^

- Don't leave connections idle in transaction after calling
  `~ConnectionPool.check()` (:ticket:`#144`).


psycopg_pool 3.0
----------------

- First release on PyPI.
