import os
import sys
import time
import sysconfig
import threading
import subprocess as sp
from random import random
from concurrent.futures import ThreadPoolExecutor

import pytest

import psycopg

from .utils import run_threads
from ._test_connection import testctx  # noqa: F401  # fixture

pytestmark = pytest.mark.free_threading

skip_gil = pytest.mark.skipif(
    not sysconfig.get_config_var("Py_GIL_DISABLED")
    or os.environ.get("PYTHON_GIL") == "1"
    or sys._xoptions.get("gil") == "1",
    reason="the GIL is enabled",
)


@skip_gil
def test_gil_disabled():
    # If something imported by the test suite enabled the GIL, the other
    # tests in this module wouldn't test what they say on the tin.
    assert not sys._is_gil_enabled()


@skip_gil
@pytest.mark.subprocess
def test_import_doesnt_enable_gil():
    script = f"""\
import sys
import psycopg
import psycopg_pool
from psycopg import _cmodule

assert psycopg.pq.__impl__ == {psycopg.pq.__impl__!r}, psycopg.pq.__impl__
assert not sys._is_gil_enabled()
"""
    cmdline = [sys.executable, "-W", "error::RuntimeWarning", "-c", script]
    sp.run(cmdline, check=True, text=True)


@pytest.mark.slow
@pytest.mark.usefixtures("testctx")
def test_concurrent_connection_insert(conn):
    nthreads = 10
    barrier = threading.Barrier(parties=nthreads)

    def worker(i):
        barrier.wait()
        with conn.cursor() as cur:
            cur.execute("insert into testctx values (%s)", (i,))

    with ThreadPoolExecutor(max_workers=nthreads) as tpe:
        futures = [tpe.submit(worker, i) for i in range(100)]
        for future in futures:
            future.result()  # to verify nothing raises

    with conn.cursor() as cur:
        cur.execute("select id from testctx")
        data = set(cur)

    assert data == {(i,) for i in range(100)}


@pytest.mark.slow
@pytest.mark.usefixtures("testctx")
def test_concurrent_connection_select(conn):
    nthreads = 10
    barrier = threading.Barrier(parties=nthreads)

    with conn.cursor() as cur:
        cur.execute("insert into testctx values (1), (2), (3)")

    def worker():
        barrier.wait()
        with conn.cursor() as cur:
            cur.execute("select id from testctx")
            assert cur.fetchall() == [(1,), (2,), (3,)]

    with ThreadPoolExecutor(max_workers=nthreads) as tpe:
        futures = [tpe.submit(worker) for _ in range(100)]
        for future in futures:
            future.result()  # to verify nothing raises


@pytest.mark.slow
@pytest.mark.usefixtures("testctx")
def test_concurrent_connection_update(conn):
    nthreads = 10
    barrier = threading.Barrier(parties=nthreads)

    with conn.cursor() as cur:
        cur.execute("insert into testctx values (0)")

    def worker():
        barrier.wait()
        with conn.cursor() as cur:
            cur.execute("update testctx set id = id + 1")

    with ThreadPoolExecutor(max_workers=nthreads) as tpe:
        futures = [tpe.submit(worker) for _ in range(100)]
        for future in futures:
            future.result()  # to verify nothing raises

    with conn.cursor() as cur:
        cur.execute("select id from testctx")
        assert cur.fetchone()[0] == 100


@pytest.mark.slow
@pytest.mark.usefixtures("testctx")
def test_concurrent_connection_cursors_share_transaction_state(conn):
    with conn.cursor() as cur:
        cur.execute("insert into testctx values (1)")
    conn.commit()

    barrier = threading.Barrier(parties=2)
    row_added = threading.Event()
    row_read = threading.Event()
    transaction_rolled_back = threading.Event()

    def writer():
        """Thread that inserts a new row but doesn't commit"""
        barrier.wait()
        with conn.cursor() as cur:
            cur.execute("insert into testctx values (2)")
        row_added.set()
        row_read.wait()
        conn.rollback()
        transaction_rolled_back.set()

    def reader():
        """Thread that should see uncommitted changes from writer"""
        barrier.wait()

        row_added.wait()
        with conn.cursor() as cur:
            cur.execute("select id from testctx order by id")
            data = [row[0] for row in cur.fetchall()]
            reader_saw = data
        row_read.set()
        transaction_rolled_back.wait()
        with conn.cursor() as cur:
            cur.execute("select id from testctx order by id")
            assert [row[0] for row in cur.fetchall()] == [1]

        return reader_saw

    with ThreadPoolExecutor(max_workers=2) as tpe:
        t1 = tpe.submit(writer)
        t2 = tpe.submit(reader)
        t1.result()  # No exception
        assert t2.result() == [1, 2]  # No exception + correct data


@pytest.mark.slow
@pytest.mark.usefixtures("testctx")
def test_error_in_one_cursor_affects_all_cursors(conn):
    with conn.cursor() as cur:
        cur.execute("insert into testctx values (1)")
    conn.commit()

    error_happened = threading.Event()

    def cause_error():
        with pytest.raises(psycopg.errors.UndefinedTable):
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM nonexistent_table")
        error_happened.set()

    def try_query_after_error():
        error_happened.wait()

        with pytest.raises(psycopg.errors.InFailedSqlTransaction):
            with conn.cursor() as cur:
                cur.execute("select id from testctx")

        # After rollback, should work again
        conn.rollback()
        with conn.cursor() as cur:
            cur.execute("select id from testctx")
            assert [row[0] for row in cur.fetchall()] == [1]

    with ThreadPoolExecutor(max_workers=2) as tpe:
        t1 = tpe.submit(cause_error)
        t2 = tpe.submit(try_query_after_error)
        t1.result()
        t2.result()


@pytest.mark.slow
def test_same_cursor_from_multiple_threads_no_crash(conn):
    """
    This is only there to verify that there's no hard crash.
    All exceptions are fine.
    """
    nthreads = 10
    barrier = threading.Barrier(parties=nthreads)

    cur = conn.cursor()

    def worker():
        """Multiple threads trying to use the same cursor"""
        barrier.wait()
        try:
            cur.execute("select 1")
        except Exception:
            pass

    with ThreadPoolExecutor(max_workers=nthreads) as tpe:
        futures = [tpe.submit(worker) for _ in range(100)]
        for future in futures:
            future.result()

    cur.close()


@pytest.mark.slow
@pytest.mark.usefixtures("testctx")
def test_connection_finish_while_executing(conn):
    with conn.cursor() as cur:
        cur.execute("insert into testctx values (1)")
    conn.commit()

    def closer():
        time.sleep(1)
        conn.close()

    def reader():
        cur = conn.cursor()
        try:
            while True:
                cur.execute("select id from testctx")
                assert [row[0] for row in cur.fetchall()] == [1]
        except Exception:
            pass

    with ThreadPoolExecutor(max_workers=2) as tpe:
        future2 = tpe.submit(reader)
        future1 = tpe.submit(closer)
        future1.result()
        future2.result()


@pytest.mark.slow
def test_connection_close_race_condition(dsn):
    conn = psycopg.connect(dsn, autocommit=True)
    barrier = threading.Barrier(parties=2)

    def reader():
        barrier.wait()
        messages = [conn.pgconn.error_message for _ in range(100)]
        return messages

    def closer():
        barrier.wait()
        conn.pgconn.finish()

    with ThreadPoolExecutor(max_workers=2) as tpe:
        reader_future = tpe.submit(reader)
        closer_future = tpe.submit(closer)
        error_messages = reader_future.result()
        closer_future.result()

    for error_message in error_messages:
        assert error_message in (b"", b"connection pointer is NULL\n")


# More uses of the same connection from several threads


@pytest.mark.slow
@pytest.mark.crdb_skip("cancel")
@pytest.mark.parametrize("method", ["cancel", "cancel_safe"])
def test_cancel_from_other_threads(conn, method):
    conn.autocommit = True
    nthreads = 8

    def work(i):
        if i == 0:
            with pytest.raises(psycopg.errors.QueryCanceled):
                conn.execute("select pg_sleep(10)")
        else:
            # Wait for the query to start, then everyone tries to cancel.
            time.sleep(0.2 + i / 100)
            getattr(conn, method)()

    for _ in range(3):
        t0 = time.time()
        run_threads(work, nthreads)
        assert time.time() - t0 < 5
        # Depending on the timing, the cancel requests which didn't find
        # a query to cancel might cancel this one.
        for _ in range(nthreads):
            try:
                assert conn.execute("select 1").fetchone() == (1,)
            except psycopg.errors.QueryCanceled:
                continue
            else:
                break
        else:
            pytest.fail("connection not working anymore")


@pytest.mark.pgbouncer_skip("notify")
@pytest.mark.slow
@pytest.mark.crdb_skip("notify")
def test_notify_handlers_concurrent(conn_cls, conn, dsn):
    # Notifications are received by any thread running a query, and they
    # shouldn't get lost or duplicated.
    nthreads = 8
    nnotifies = 200
    conn.autocommit = True
    conn.execute("listen foo")

    received = []
    lock = threading.Lock()

    def handler(n):
        with lock:
            received.append(int(n.payload))

    conn.add_notify_handler(handler)
    done = threading.Event()

    def work(i):
        if i == 0:
            try:
                with conn_cls.connect(dsn, autocommit=True) as nconn:
                    for n in range(nnotifies):
                        nconn.execute("select pg_notify('foo', %s)", [str(n)])
            finally:
                done.set()
        else:
            while not done.is_set():
                conn.execute("select 1")

    run_threads(work, nthreads)
    conn.execute("select 1")
    assert sorted(received) == list(range(nnotifies))


@pytest.mark.slow
def test_close_while_querying(conn_cls, dsn):
    # Closing a connection used by other threads makes their queries fail
    # with a clean error.
    def work(conn, i):
        if i == 0:
            time.sleep(random() * 0.005)
            conn.close()
        else:
            with pytest.raises(psycopg.OperationalError):
                while True:
                    conn.execute("select generate_series(1, 100)").fetchall()

    for _ in range(50):
        conn = conn_cls.connect(dsn, autocommit=True)
        run_threads(lambda i: work(conn, i), 4)
        assert conn.closed


@pytest.mark.pgbouncer_skip("notify")
@pytest.mark.slow
@pytest.mark.crdb_skip("notify")
def test_notifies_generator_while_querying(conn_cls, conn, dsn):
    # The generator owns the connection: the other threads wait for it.
    nthreads = 8
    nnotifies = 50
    conn.autocommit = True
    conn.execute("listen foo")
    listening = threading.Event()

    def work(i):
        if i == 0:
            rv = []
            gen = conn.notifies(timeout=5, stop_after=nnotifies)
            for n in gen:
                # The generator takes the lock at the first iteration
                listening.set()
                rv.append(int(n.payload))
            return rv
        elif i == 1:
            with conn_cls.connect(dsn, autocommit=True) as nconn:
                nconn.execute("select pg_notify('foo', '0')")
                listening.wait(5)
                for n in range(1, nnotifies):
                    nconn.execute("select pg_notify('foo', %s)", [str(n)])
        else:
            listening.wait(5)
            for n in range(10):
                assert conn.execute("select %s::int", [n]).fetchone() == (n,)

    rvs = run_threads(work, nthreads)
    assert rvs[0] == list(range(nnotifies))


@pytest.mark.pgbouncer_skip("prepared statements")
@pytest.mark.slow
def test_prepared_statements_concurrent(conn):
    # Threads using more queries than the prepared statements cache allows:
    # statements get prepared and deallocated all the time.
    conn.autocommit = True
    conn.prepare_threshold = 2
    conn.prepared_max = 5
    nthreads = 8

    def work(i):
        for n in range(200):
            q = (n * (i + 1)) % 12
            cur = conn.execute(f"select %s::int + {q}", [n])
            assert cur.fetchone() == (n + q,)

    run_threads(work, nthreads)

    # The statements on the server must be the ones the connection knows.
    # Run the check twice: the first time the query enters the cache and
    # might evict a statement, which is deallocated after the query has run.
    # CockroachDB reports the unnamed statement too.
    for _ in range(2):
        cur = conn.execute(
            "select name from pg_prepared_statements where name <> ''", prepare=False
        )
    assert {r[0].encode() for r in cur} == set(conn._prepared._names.values())


@pytest.mark.slow
@pytest.mark.usefixtures("testctx")
def test_transactions_and_cursors_concurrent(conn):
    # Each thread uses its own cursor in the shared transaction.
    nthreads = 8

    def work(i):
        with conn.cursor() as cur:
            cur.executemany(
                "insert into testctx values (%s)",
                [(i * 1000 + n,) for n in range(50)],
            )
            cur.execute(
                "select count(*) from testctx where id >= %s and id < %s",
                [i * 1000, (i + 1) * 1000],
            )
            assert cur.fetchone() == (50,)

    run_threads(work, nthreads)
    conn.commit()
    assert conn.execute("select count(*) from testctx").fetchone() == (400,)


# Misuse
#
# These objects are not designed to be shared among threads and no real
# program should do it. These tests are an excess of safety: they only check
# that, with the objects below, concurrent use fails with an exception rather
# than with a crash or a hang. It is not a guarantee extended to other objects:
# for instance sharing a Cursor or a Copy can crash the program.


def ignore_errors(f, *args, **kwargs):
    try:
        return f(*args, **kwargs)
    except Exception:
        pass


@pytest.mark.slow
@pytest.mark.pipeline
def test_misuse_pipeline(conn):
    conn.autocommit = True

    def work(p, i):
        cur = conn.cursor()
        for n in range(50):
            if i % 4 == 0:
                ignore_errors(p.sync)
            else:
                ignore_errors(cur.execute, "select %s::int", [n])
                ignore_errors(cur.fetchone)

    def run():
        with conn.pipeline() as p:
            run_threads(lambda i: work(p, i))

    ignore_errors(run)


@pytest.mark.slow
def test_misuse_transaction(conn):
    def work(i):
        for n in range(20):
            try:
                with conn.transaction():
                    conn.execute("select 1")
                    if (i + n) % 3 == 0:
                        raise psycopg.Rollback
            except Exception:
                pass

    run_threads(work)
