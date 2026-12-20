"""
Tests for the use of a pool from many threads.
"""

import time
import threading
from queue import Queue

import pytest

import psycopg

from ..utils import run_threads

try:
    import psycopg_pool as pool
except ImportError:
    # Tests should have been skipped if the package is not available
    pass

pytestmark = pytest.mark.free_threading

NTHREADS = 16
NQUERIES = 50


@pytest.fixture(params=["ConnectionPool", "NullConnectionPool"])
def pool_cls(request):
    return getattr(pool, request.param)


def make_pool(pool_cls, dsn, **kwargs):
    min_size = 0 if issubclass(pool_cls, pool.NullConnectionPool) else 2
    return pool_cls(dsn, min_size=min_size, max_size=4, **kwargs)


def check_idle(p):
    """Check that a pool is consistent after everyone returned a connection."""
    stats = p.get_stats()
    assert stats.get("requests_waiting", 0) == 0
    assert stats.get("requests_errors", 0) == 0
    assert stats.get("returns_bad", 0) == 0
    assert stats.get("connections_lost", 0) == 0
    assert stats["pool_min"] <= stats["pool_size"] <= stats["pool_max"]
    if isinstance(p, pool.NullConnectionPool):
        # A connection might be still closing in a worker
        for _ in range(50):
            if p.get_stats()["pool_size"] == 0:
                break
            time.sleep(0.1)
        else:
            pytest.fail("null pool still has connections")
    else:
        # The connections are returned or being replaced by a worker
        assert stats["pool_available"] <= stats["pool_size"]
    return stats


@pytest.mark.slow
def test_contention(pool_cls, dsn):
    def work(i):
        for n in range(NQUERIES):
            with p.connection() as conn:
                cur = conn.execute("select %s::int, %s::int", [i, n])
                assert cur.fetchone() == (i, n)

    with make_pool(pool_cls, dsn) as p:
        p.wait()
        run_threads(work, NTHREADS)
        stats = check_idle(p)
        assert stats["requests_num"] == NTHREADS * NQUERIES
        assert stats["requests_queued"] > 0


@pytest.mark.slow
def test_getconn_putconn_other_thread(pool_cls, dsn):
    # A connection may be returned by a thread different from the one who
    # obtained it.
    queue: Queue[psycopg.Connection | None] = Queue()

    def work(i):
        if i % 2:
            for n in range(NQUERIES):
                conn = p.getconn()
                assert conn.execute("select 1").fetchone() == (1,)
                queue.put(conn)
            queue.put(None)
        else:
            while (conn := queue.get()) is not None:
                assert conn.execute("select 2").fetchone() == (2,)
                p.putconn(conn)

    with make_pool(pool_cls, dsn) as p:
        p.wait()
        run_threads(work, NTHREADS)
        stats = check_idle(p)
        assert stats["requests_num"] == NTHREADS * NQUERIES // 2


@pytest.mark.slow
def test_resize_contention(dsn):
    done = threading.Event()

    def work(i):
        if i == 0:
            try:
                for n in range(20):
                    for min_size, max_size in [(1, 2), (4, 8), (2, 4)]:
                        p.resize(min_size, max_size)
                        with p.connection() as conn:
                            conn.execute("select pg_sleep(0.001)")
            finally:
                done.set()
        else:
            while not done.is_set():
                with p.connection() as conn:
                    assert conn.execute("select %s::int", [i]).fetchone() == (i,)

    with pool.ConnectionPool(dsn, min_size=2, max_size=4) as p:
        p.wait()
        run_threads(work, NTHREADS)
        check_idle(p)


@pytest.mark.slow
def test_maintenance_contention(pool_cls, dsn):
    done = threading.Event()

    def work(i):
        if i == 0:
            try:
                for n in range(20):
                    p.check()
                    p.drain()
                    p.get_stats()
            finally:
                done.set()
        else:
            while not done.is_set():
                with p.connection() as conn:
                    assert conn.execute("select %s::int", [i]).fetchone() == (i,)

    with make_pool(pool_cls, dsn) as p:
        p.wait()
        run_threads(work, NTHREADS)
        check_idle(p)


@pytest.mark.slow
def test_bad_connections_contention(dsn):
    # Connections returned broken or in a bad state are discarded and
    # replaced, without the pool losing track of them.
    def work(i):
        for n in range(NQUERIES):
            try:
                with p.connection() as conn:
                    if (i + n) % 5 == 0:
                        conn.close()
                    elif (i + n) % 5 == 1:
                        conn.execute("wat")
                    else:
                        assert conn.execute("select 1").fetchone() == (1,)
            except psycopg.errors.SyntaxError:
                pass

    with pool.ConnectionPool(dsn, min_size=2, max_size=4) as p:
        p.wait()
        run_threads(work, NTHREADS)
        p.wait()
        stats = p.get_stats()
        assert stats["requests_num"] == NTHREADS * NQUERIES
        assert stats["pool_min"] <= stats["pool_size"] <= stats["pool_max"]
        assert stats.get("requests_errors", 0) == 0
        with p.connection() as conn:
            assert conn.execute("select 1").fetchone() == (1,)


@pytest.mark.slow
def test_close_while_in_use(pool_cls, dsn):
    started = threading.Barrier(NTHREADS)

    def work(i):
        nqueries = 0
        try:
            while True:
                with p.connection() as conn:
                    conn.execute("select 1")
                nqueries += 1
                if nqueries == 5:
                    started.wait(10)
        except pool.PoolClosed:
            return nqueries

    def closer(i):
        if i == 0:
            started.wait(10)
            p.close()
        else:
            return work(i)

    p = make_pool(pool_cls, dsn, open=True)
    p.wait()
    rvs = run_threads(closer, NTHREADS)
    assert p.closed
    assert all(n >= 5 for n in rvs[1:])
    with pytest.raises(pool.PoolClosed):
        p.getconn()


@pytest.mark.slow
def test_open_close_concurrent(pool_cls, dsn):
    # Opening and closing a pool from different threads shouldn't leave it
    # in an inconsistent state.
    def work(i):
        for n in range(10):
            try:
                if i % 2:
                    p.open()
                    with p.connection(timeout=1) as conn:
                        conn.execute("select 1")
                else:
                    p.close()
            except (pool.PoolClosed, pool.PoolTimeout, psycopg.OperationalError):
                pass

    for _ in range(5):
        p = make_pool(pool_cls, dsn, open=False)
        try:
            run_threads(work, 8)
        finally:
            p.close()
        assert p.closed
