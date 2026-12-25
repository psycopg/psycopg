from __future__ import annotations

import sys
import time
import signal
import asyncio
import threading
import subprocess as sp
from asyncio import create_task
from secrets import token_hex
from asyncio.queues import Queue

import pytest

import psycopg
from psycopg import errors as e


@pytest.mark.slow
async def test_commit_concurrency(aconn):
    # Check the condition reported in psycopg2#103
    # Because of bad status check, we commit even when a commit is already on
    # its way. We can detect this condition by the warnings.
    notices = Queue()  # type: ignore[var-annotated]
    aconn.add_notice_handler(lambda diag: notices.put_nowait(diag.message_primary))
    stop = False

    async def committer():
        while not stop:
            await aconn.commit()
            await asyncio.sleep(0)  # Allow the other worker to work

    async def runner():
        nonlocal stop
        cur = aconn.cursor()
        for i in range(1000):
            await cur.execute("select %s;", (i,))
            await aconn.commit()

        # Stop the committer thread
        stop = True

    await asyncio.gather(committer(), runner())
    assert notices.empty(), "%d notices raised" % notices.qsize()


@pytest.mark.slow
async def test_concurrent_execution(aconn_cls, dsn):
    async def worker():
        cnn = await aconn_cls.connect(dsn)
        cur = cnn.cursor()
        await cur.execute("select pg_sleep(0.5)")
        await cur.close()
        await cnn.close()

    workers = [worker(), worker()]
    t0 = time.time()
    await asyncio.gather(*workers)
    assert time.time() - t0 < 0.8, "something broken in concurrency"


async def canceller(aconn, errors):
    try:
        await asyncio.sleep(0.5)
        await aconn.cancel_safe()
    except Exception as exc:
        errors.append(exc)


@pytest.mark.slow
@pytest.mark.crdb_skip("cancel")
async def test_cancel(aconn):
    async def worker():
        cur = aconn.cursor()
        with pytest.raises(e.QueryCanceled):
            await cur.execute("select pg_sleep(2)")

    errors: list[Exception] = []
    workers = [worker(), canceller(aconn, errors)]

    t0 = time.time()
    await asyncio.gather(*workers)

    t1 = time.time()
    assert not errors
    assert 0.0 < t1 - t0 < 1.0

    # still working
    await aconn.rollback()
    cur = aconn.cursor()
    await cur.execute("select 1")
    assert await cur.fetchone() == (1,)


@pytest.mark.slow
@pytest.mark.crdb_skip("cancel")
async def test_cancel_stream(aconn):
    async def worker():
        cur = aconn.cursor()
        with pytest.raises(e.QueryCanceled):
            async for row in cur.stream("select pg_sleep(2)"):
                pass

    errors: list[Exception] = []
    workers = [worker(), canceller(aconn, errors)]

    t0 = time.time()
    await asyncio.gather(*workers)

    t1 = time.time()
    assert not errors
    assert 0.0 < t1 - t0 < 1.0

    # still working
    await aconn.rollback()
    cur = aconn.cursor()
    await cur.execute("select 1")
    assert await cur.fetchone() == (1,)


@pytest.mark.slow
@pytest.mark.timing
@pytest.mark.crdb_skip("pg_terminate_backend")
async def test_identify_closure(aconn_cls, dsn):
    async def closer():
        await asyncio.sleep(0.2)
        await conn2.execute(
            "select pg_terminate_backend(%s)", [aconn.pgconn.backend_pid]
        )

    aconn = await aconn_cls.connect(dsn)
    conn2 = await aconn_cls.connect(dsn)
    try:
        t = create_task(closer())
        t0 = time.time()
        try:
            with pytest.raises(psycopg.OperationalError):
                await aconn.execute("select pg_sleep(1.0)")
            t1 = time.time()
            assert 0.2 < t1 - t0 < 0.4
        finally:
            await asyncio.gather(t)
    finally:
        await aconn.close()
        await conn2.close()


@pytest.mark.slow
@pytest.mark.subprocess
@pytest.mark.skipif(
    sys.platform == "win32", reason="don't know how to Ctrl-C on Windows"
)
@pytest.mark.timing
@pytest.mark.crdb_skip("cancel")
def test_ctrl_c_handler(dsn):
    script = f"""\
import signal
import asyncio
import psycopg

async def main():
    ctrl_c = False
    loop = asyncio.get_running_loop()
    async with await psycopg.AsyncConnection.connect({dsn!r}) as conn:
        loop.add_signal_handler(signal.SIGINT, conn.cancel)
        cur = conn.cursor()
        try:
            await cur.execute("select pg_sleep(2)")
        except psycopg.errors.QueryCanceled:
            ctrl_c = True

        assert ctrl_c, "ctrl-c not received"
        assert (
            conn.info.transaction_status == psycopg.pq.TransactionStatus.INERROR
        ), f"transaction status: {{conn.info.transaction_status!r}}"

        await conn.rollback()
        assert (
            conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
        ), f"transaction status: {{conn.info.transaction_status!r}}"

        await cur.execute("select 1")
        assert (await cur.fetchone()) == (1,)

asyncio.run(main())
"""
    if sys.platform == "win32":
        creationflags = sp.CREATE_NEW_PROCESS_GROUP
        sig = signal.CTRL_C_EVENT
    else:
        creationflags = 0
        sig = signal.SIGINT

    proc = sp.Popen([sys.executable, "-s", "-c", script], creationflags=creationflags)
    with pytest.raises(sp.TimeoutExpired):
        outs, errs = proc.communicate(timeout=1)

    proc.send_signal(sig)
    proc.communicate()
    assert proc.returncode == 0


@pytest.mark.slow
@pytest.mark.subprocess
@pytest.mark.crdb("skip")
def test_ctrl_c(conn, dsn):
    # https://github.com/psycopg/psycopg/issues/543
    # The coroutine doesn't receive KeyboardInterrupt but CancelledError: on
    # Python >= 3.11 asyncio.run() handles SIGINT by cancelling the main task;
    # on previous versions (and on Windows, where the script handles SIGBREAK)
    # KeyboardInterrupt is raised in the event loop and asyncio.run() cancels
    # the pending tasks.
    conn.autocommit = True

    # Use a different name at every run: if the test fails it may leave the
    # backend running, which would be found by a following attempt.
    appname = f"test_ctrl_c_{token_hex(4)}"
    script = f"""\
import sys
import signal
import asyncio
import selectors
import psycopg

if sys.platform == "win32":
    # Ctrl-C cannot be sent to a single process group: use Ctrl-Break instead.
    signal.signal(signal.SIGBREAK, signal.default_int_handler)

async def main():
    async with await psycopg.AsyncConnection.connect(
        {dsn!r}, application_name={appname!r}
    ) as conn:
        await conn.execute("select pg_sleep(5)")

kwargs = {{}}
if sys.platform == "win32":
    if sys.version_info >= (3, 12):
        kwargs["loop_factory"] = lambda: asyncio.SelectorEventLoop(
            selectors.SelectSelector()
        )
    else:
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

asyncio.run(main(), **kwargs)
"""
    if sys.platform == "win32":
        creationflags = sp.CREATE_NEW_PROCESS_GROUP
        sig = signal.CTRL_BREAK_EVENT
    else:
        creationflags = 0
        sig = signal.SIGINT

    proc = None

    def run_process():
        nonlocal proc
        proc = sp.Popen(
            [sys.executable, "-s", "-c", script],
            creationflags=creationflags,
            stderr=sp.PIPE,
        )
        proc.communicate()

    t = threading.Thread(target=run_process)
    t.start()

    # Wait for the query to be running, otherwise the cancel request might
    # reach the server before the query and be ignored.
    for i in range(50):
        cur = conn.execute(
            """
            select pid from pg_stat_activity
            where application_name = %s and state = 'active'
            """,
            (appname,),
        )
        if rec := cur.fetchone():
            pid = rec[0]
            break
        time.sleep(0.1)
    else:
        assert False, "query didn't start?"

    t0 = time.time()
    assert proc
    proc.send_signal(sig)
    proc.wait()

    for i in range(20):
        cur = conn.execute("select 1 from pg_stat_activity where pid = %s", (pid,))
        if not cur.fetchone():
            break
        time.sleep(0.1)
    else:
        assert False, "process didn't stop?"

    t1 = time.time()
    assert t1 - t0 < 1.0


@pytest.mark.slow
@pytest.mark.subprocess
@pytest.mark.crdb("skip")
def test_systemexit_cancels_query(conn, dsn):
    # https://github.com/psycopg/psycopg/issues/1384
    # SystemExit raised by the signal handler is usually raised in the event
    # loop, not in the coroutine, which receives a CancelledError instead
    # when asyncio.run() cancels the pending tasks.
    conn.autocommit = True

    APPNAME = "test_systemexit_cancels_query"
    EXIT_CODE = 42
    script = f"""\
import sys
import signal
import asyncio
import selectors
import psycopg

# On Windows SIGTERM cannot be handled: use Ctrl-Break instead.
sig = signal.SIGBREAK if sys.platform == "win32" else signal.SIGTERM
signal.signal(sig, lambda signum, frame: sys.exit({EXIT_CODE}))

async def main():
    async with await psycopg.AsyncConnection.connect(
        {dsn!r}, application_name={APPNAME!r}
    ) as conn:
        await conn.execute("select pg_sleep(60)")

kwargs = {{}}
if sys.platform == "win32":
    if sys.version_info >= (3, 12):
        kwargs["loop_factory"] = lambda: asyncio.SelectorEventLoop(
            selectors.SelectSelector()
        )
    else:
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

asyncio.run(main(), **kwargs)
"""

    if sys.platform == "win32":
        creationflags = sp.CREATE_NEW_PROCESS_GROUP
        sig = signal.CTRL_BREAK_EVENT
    else:
        creationflags = 0
        sig = signal.SIGTERM

    proc = sp.Popen([sys.executable, "-s", "-c", script], creationflags=creationflags)
    try:
        # Wait for the query to be running, otherwise the signal might be
        # received before the query is sent and there is nothing to cancel.
        for i in range(50):
            cur = conn.execute(
                """
                select pid from pg_stat_activity
                where application_name = %s and state = 'active'
                """,
                (APPNAME,),
            )
            if rec := cur.fetchone():
                pid = rec[0]
                break
            time.sleep(0.1)
        else:
            assert False, "query didn't start?"

        t0 = time.time()
        proc.send_signal(sig)
        # Make sure the script exited via SystemExit, not by the signal.
        assert proc.wait(timeout=10) == EXIT_CODE

        # Closing the connection is not enough to stop the backend: the query
        # would keep running until pg_sleep() returns, unless canceled.
        for i in range(20):
            cur = conn.execute("select 1 from pg_stat_activity where pid = %s", (pid,))
            if not cur.fetchone():
                break
            time.sleep(0.1)
        else:
            conn.execute("select pg_cancel_backend(%s)", (pid,))
            assert False, "query not canceled on SystemExit"

        t1 = time.time()
        assert t1 - t0 < 1.0

    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()


@pytest.mark.slow
@pytest.mark.subprocess
@pytest.mark.parametrize("itimername, signame", [("ITIMER_REAL", "SIGALRM")])
def test_eintr(dsn, itimername, signame):
    try:
        itimer = int(getattr(signal, itimername))
        sig = int(getattr(signal, signame))
    except AttributeError:
        pytest.skip(f"unknown interrupt timer: {itimername}")

    script = f"""\
import signal
import asyncio
import psycopg

def signal_handler(signum, frame):
    assert signum == {sig!r}

# Install a handler for the signal
signal.signal({sig!r}, signal_handler)

# Restart system calls interrupted by the signal
signal.siginterrupt({sig!r}, False)


async def main():
    async with await psycopg.AsyncConnection.connect({dsn!r}) as conn:
        # Fire an interrupt signal every 0.25 seconds
        signal.setitimer({itimer!r}, 0.25, 0.25)

        cur = conn.cursor()
        await cur.execute("select 'ok' from pg_sleep(0.5)")
        print((await cur.fetchone())[0])

asyncio.run(main())
"""
    cp = sp.run(
        [sys.executable, "-s"], input=script, text=True, stdout=sp.PIPE, stderr=sp.PIPE
    )
    assert "InterruptedError" not in cp.stderr
    assert (
        cp.returncode == 0
    ), f"script terminated with {signal.Signals(abs(cp.returncode)).name}"
    assert cp.stdout.rstrip() == "ok"


@pytest.mark.slow
@pytest.mark.crdb("skip")
@pytest.mark.skipif(
    sys.platform == "win32",
    reason="Fails with: An operation was attempted on something that is not a socket",
)
async def test_concurrent_close(dsn, aconn):
    # Test issue #608: concurrent closing shouldn't hang the server
    # (although, at the moment, it doesn't cancel a running query).
    pid = aconn.info.backend_pid
    await aconn.set_autocommit(True)

    async def worker():
        try:
            await aconn.execute("select pg_sleep(3)")
        except psycopg.OperationalError:
            pass  # expected

    t0 = time.time()
    task = create_task(worker())
    await asyncio.sleep(0.5)

    async def test():
        async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as conn1:
            cur = await conn1.execute(
                "select query from pg_stat_activity where pid = %s", [pid]
            )
            assert await cur.fetchone()
            await aconn.close()
            await asyncio.gather(task)
            await asyncio.sleep(0.5)
            t = time.time()
            # TODO: this statement can pass only if we send cancel on close
            # but because async cancelling is not available in the libpq,
            # we'd rather not do it.
            # cur = await conn1.execute(
            #     "select query from pg_stat_activity where pid = %s", [pid]
            # )
            # assert not await cur.fetchone()
            assert t - t0 < 2

    await asyncio.wait_for(test(), 5.0)


@pytest.mark.parametrize("what", ["commit", "rollback", "error"])
async def test_transaction_concurrency(aconn, what):
    await aconn.set_autocommit(True)

    evs = [asyncio.Event() for i in range(3)]

    async def worker(unlock, wait_on):
        with pytest.raises(e.ProgrammingError) as ex:
            async with aconn.transaction():
                unlock.set()
                await wait_on.wait()
                await aconn.execute("select 1")

                if what == "error":
                    1 / 0
                elif what == "rollback":
                    raise psycopg.Rollback()
                else:
                    assert what == "commit"

        if what == "error":
            assert "transaction rollback" in str(ex.value)
            assert isinstance(ex.value.__context__, ZeroDivisionError)
        elif what == "rollback":
            assert "transaction rollback" in str(ex.value)
            assert isinstance(ex.value.__context__, psycopg.Rollback)
        else:
            assert "transaction commit" in str(ex.value)

    # Start a first transaction in a task
    t1 = create_task(worker(unlock=evs[0], wait_on=evs[1]))
    await evs[0].wait()

    # Start a nested transaction in a task
    t2 = create_task(worker(unlock=evs[1], wait_on=evs[2]))

    # Terminate the first transaction before the second does
    await asyncio.gather(t1)
    evs[2].set()
    await asyncio.gather(t2)


@pytest.mark.slow
def test_type_error_shadow(dsn):
    script = f"""\
import sys
import uuid
import asyncio
import selectors

import psycopg

DSN = {dsn!r}
excs = []


async def connect() -> psycopg.AsyncConnection:
    return await psycopg.AsyncConnection.connect(DSN, autocommit=True)


async def worker(task_index: int, conn: psycopg.AsyncConnection) -> None:
    try:
        async with conn.cursor() as cur:
            await cur.executemany(
                "INSERT INTO lotsa_rows_table (id, task_index) VALUES (%s, %s)",
                [(uuid.uuid4(), task_index) for i in range(50000)],
            )
    except BaseException as be:
        excs.append(be)
        raise


async def crashing() -> None:
    1 / 0


async def main() -> None:
    async with await connect() as conn:
        await conn.execute("DROP TABLE IF EXISTS lotsa_rows_table")
        await conn.execute(
            "CREATE TABLE lotsa_rows_table (id uuid PRIMARY KEY, task_index INT)"
        )

    # create three tasks that each insert a large number of rows
    conns = [await connect() for i in range(3)]
    tasks = [asyncio.create_task(worker(i, conn=conns[i])) for i in range(3)]

    # create one more task that fails immediately
    tasks.append(asyncio.create_task(crashing()))

    try:
        await asyncio.gather(*tasks)
    except ZeroDivisionError:
        pass
    else:
        raise AssertionError("ValueError not raised")


if __name__ == "__main__":
    kwargs = {{}}
    if sys.platform == "win32":
        if sys.version_info >= (3, 12):
            kwargs["loop_factory"] = lambda: asyncio.SelectorEventLoop(
                selectors.SelectSelector()
            )
        else:
            asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

    try:
        asyncio.run(main(), **kwargs)
    finally:
        assert excs, "No exception raised by workers"
        for ex in excs:
            assert isinstance(ex, asyncio.CancelledError), f"raised {{ex!r}} instead"
"""

    sp.run([sys.executable, "-s"], input=script, text=True, check=True)
