import sys
import time
import select  # noqa: used in pytest.mark.skipif
import socket

import pytest

import psycopg
from psycopg import generators, waiting
from psycopg.pq import ConnStatus, ExecStatus
from psycopg.conninfo import make_conninfo

from .acompat import AEvent, asleep, gather, skip_async, skip_sync, spawn

skip_if_not_linux = pytest.mark.skipif(
    not sys.platform.startswith("linux"), reason="non-Linux platform"
)

if True:  # ASYNC
    pytestmark = [pytest.mark.anyio]
    waitfns = ["wait_async"]
    connfns = ["wait_connect_async"]
else:
    connfns = [
        "wait_connect",
        "wait_connect_gen",
        pytest.param(
            "wait_connect_c",
            marks=pytest.mark.skipif("psycopg.pq.__impl__ == 'python'"),
        ),
    ]
    waitfns = [
        "wait",
        "wait_selector",
        pytest.param(
            "wait_select", marks=pytest.mark.skipif("not hasattr(select, 'select')")
        ),
        pytest.param(
            "wait_epoll", marks=pytest.mark.skipif("not hasattr(select, 'epoll')")
        ),
        pytest.param(
            "wait_poll", marks=pytest.mark.skipif("not hasattr(select, 'poll')")
        ),
        pytest.param(
            "wait_c", marks=pytest.mark.skipif("psycopg.pq.__impl__ == 'python'")
        ),
    ]


events = ["R", "W", "RW"]
intervals = [0, 0.2, 2]


def tgen(wait, times=1):
    """A generator waiting for a specific event and returning what waited on."""
    assert times >= 1
    for _ in range(times):
        r = yield wait
    return r


@pytest.mark.parametrize("interval", intervals)
async def test_wait_conn(dsn, interval):
    gen = generators.connect(dsn)
    conn = await waiting.wait_conn_async(gen, interval)
    assert conn.status == ConnStatus.OK


@pytest.mark.crdb("skip", reason="can connect to any db name")
async def test_wait_conn_bad(dsn):
    gen = generators.connect(make_conninfo(dsn, dbname="nosuchdb"))
    with pytest.raises(psycopg.OperationalError):
        await waiting.wait_conn_async(gen)


@pytest.mark.slow
@pytest.mark.timing
@pytest.mark.parametrize("interval", [0, 0.1])
async def test_wait_conn_with_timeout_expired(proxy, interval):
    with proxy.deaf_listen():
        gen = generators.connect(proxy.client_dsn)
        t0 = time.time()
        with pytest.raises(psycopg.errors._WaitTimeout):
            await waiting.wait_conn_async(gen, interval, timeout=0.25)
        dt = time.time() - t0
    assert dt == pytest.approx(0.25, abs=0.03)


@pytest.mark.parametrize("connfn", connfns)
@pytest.mark.parametrize("interval", intervals)
async def test_wait_connect(dsn, connfn, interval):
    connfn = getattr(waiting, connfn)
    pgconn = generators.connect_start(dsn)
    assert pgconn.status != ConnStatus.OK
    await connfn(pgconn, interval)
    assert pgconn.status == ConnStatus.OK
    assert pgconn.nonblocking


@pytest.mark.parametrize("connfn", connfns)
@pytest.mark.parametrize("timeout", [None, 10])
async def test_wait_connect_timeout_not_expired(dsn, connfn, timeout):
    connfn = getattr(waiting, connfn)
    pgconn = generators.connect_start(dsn)
    await connfn(pgconn, 0.1, timeout=timeout)
    assert pgconn.status == ConnStatus.OK


@pytest.mark.crdb("skip", reason="can connect to any db name")
@pytest.mark.parametrize("connfn", connfns)
async def test_wait_connect_bad(dsn, connfn):
    connfn = getattr(waiting, connfn)
    dsn = make_conninfo(dsn, dbname="nosuchdb")
    pgconn = generators.connect_start(dsn)
    with pytest.raises(psycopg.OperationalError, match="nosuchdb") as ex:
        await connfn(pgconn, 0.1)
    assert pgconn.status == ConnStatus.BAD
    assert ex.value.pgconn
    assert ex.value.pgconn.status == ConnStatus.BAD


@pytest.mark.parametrize("connfn", connfns)
async def test_wait_connect_refused(connfn):
    connfn = getattr(waiting, connfn)
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]

    dsn = f"host=127.0.0.1 port={port}"
    pgconn = generators.connect_start(dsn)
    with pytest.raises(
        psycopg.OperationalError, match=r"(Connection refused)|(connect\(\) failed)"
    ):
        await connfn(pgconn, 0.1, timeout=5)


@pytest.mark.slow
@pytest.mark.timing
@pytest.mark.parametrize("connfn", connfns)
@pytest.mark.parametrize("interval", [0, 0.1])
async def test_wait_connect_with_timeout_expired(proxy, connfn, interval):
    connfn = getattr(waiting, connfn)
    with proxy.deaf_listen():
        pgconn = generators.connect_start(proxy.client_dsn)
        t0 = time.time()
        with pytest.raises(psycopg.errors._WaitTimeout):
            await connfn(pgconn, interval, timeout=0.25)
        dt = time.time() - t0
    assert dt == pytest.approx(0.25, abs=0.03)
    assert pgconn.status == ConnStatus.BAD


@skip_async
@pytest.mark.slow
@pytest.mark.timing
@pytest.mark.skipif("sys.platform == 'win32'", reason="no SIGALRM")
@pytest.mark.parametrize("connfn", connfns)
async def test_wait_connect_interrupt(proxy, connfn):
    import signal

    connfn = getattr(waiting, connfn)
    with proxy.deaf_listen():
        pgconn = generators.connect_start(proxy.client_dsn)
        # Raise KeyboardInterrupt during the connection, as Ctrl-C would.
        handler = signal.signal(signal.SIGALRM, signal.default_int_handler)
        signal.setitimer(signal.ITIMER_REAL, 0.25)
        t0 = time.time()
        try:
            with pytest.raises(KeyboardInterrupt):
                await connfn(pgconn, 0.1, timeout=2)
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
            signal.signal(signal.SIGALRM, handler)
        dt = time.time() - t0
    assert pgconn.status == ConnStatus.BAD
    assert dt == pytest.approx(0.25, abs=0.15)


@pytest.mark.slow
@pytest.mark.skipif("sys.platform != 'linux'")
@pytest.mark.parametrize("interval", [i for i in intervals if i > 0])
@pytest.mark.parametrize("ready", ["R", "NONE"])
@pytest.mark.parametrize("event", ["R", "RW"])
@pytest.mark.parametrize("nevents", [1, 2])
@pytest.mark.parametrize("waitfn", waitfns)
async def test_wait_r(waitfn, event, nevents, ready, interval, request):
    # Test that wait functions handle waiting and returning state correctly
    # This test doesn't work on macOS for some internal race condition betwwn
    # listen/connect/accept.
    waitfn = getattr(waiting, waitfn)
    wait = getattr(waiting.Wait, event)
    ready = getattr(waiting.Ready, ready)
    delay = interval / 2

    port = None
    ev = AEvent()

    async def writer():
        # Wake up the socket, or let it time out, according to the expected `ready`.
        await ev.wait()
        assert port
        await asleep(delay)
        if ready == waiting.Ready.R:
            with socket.create_connection(("127.0.0.1", port)):
                pass

    tasks = [spawn(writer)]

    try:
        with socket.socket() as s:
            # Make a listening socket
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
            s.listen(10)
            s.setblocking(False)
            # Let the writer start
            ev.set()
            # Wait for socket ready to read or timing out
            t0 = time.time()
            r = await waitfn(tgen(wait, times=nevents), s.fileno(), interval)
            dt = time.time() - t0
            # Check timing and received waiting state
            assert r == ready
            if check_timing(request):
                exptime = {
                    waiting.Ready.R: delay,
                    waiting.Ready.NONE: nevents * interval,
                }[ready]
                assert exptime <= dt < (exptime * 1.2)
    finally:
        await gather(*tasks)


@pytest.mark.slow
@pytest.mark.skipif("sys.platform == 'linux'")
@pytest.mark.parametrize("interval", [2])
@pytest.mark.parametrize("ready", ["R", "NONE"])
@pytest.mark.parametrize("nevents", [1, 2])
@pytest.mark.parametrize("waitfn", waitfns)
async def test_wait_r_no_linux(waitfn, nevents, ready, interval, request):
    # A version of test_wait_r that works on macOS too, but doesn't allow to
    # test for the RW wait (because it seems that the sockets returned by
    # socketpair() is immediately w-ready, including the r one.
    waitfn = getattr(waiting, waitfn)
    wait = waiting.Wait.R
    ready = getattr(waiting.Ready, ready)
    delay = interval / 2

    ev = AEvent()

    async def writer():
        # Wake up the socket, or let it time out, according to the expected `ready`.
        await ev.wait()
        await asleep(delay)
        if ready == waiting.Ready.R:
            for att in range(10):
                try:
                    ws.sendall(b"hi")
                    ws.close()
                except Exception as ex:
                    the_ex = ex
                    await asleep(0.1)
                else:
                    break
            else:
                pytest.fail(
                    f"failed after many attempts. Socket: {ws}, Last error: {the_ex}"
                )

    tasks = [spawn(writer)]
    try:
        rs, ws = socket.socketpair()
        rs.setblocking(False)
        ws.setblocking(False)
        # Let the writer start
        ev.set()
        # Wait for socket ready to read or timing out
        t0 = time.time()
        r = await waitfn(tgen(wait, times=nevents), rs.fileno(), interval)
        dt = time.time() - t0
        # Check timing and received waiting state
        assert r == ready
        if check_timing(request):
            exptime = {
                waiting.Ready.R: delay,
                waiting.Ready.NONE: nevents * interval,
            }[ready]
            assert exptime <= dt < (exptime * 1.2)
    finally:
        await gather(*tasks)
        rs.close()
        ws.close()


@pytest.mark.parametrize("ready", ["R", "NONE"])
@pytest.mark.parametrize("event", ["R", "RW"])
@pytest.mark.parametrize("nevents", [1, 2])
@pytest.mark.parametrize("waitfn", waitfns)
async def test_wait_r_nowait(waitfn, event, nevents, ready, request):
    # Test that wait functions handle a poll when called with no timeout
    waitfn = getattr(waiting, waitfn)
    wait = getattr(waiting.Wait, event)
    ready = getattr(waiting.Ready, ready)

    port = None
    ev1 = AEvent()
    ev2 = AEvent()
    ev3 = AEvent()

    async def writer():
        await ev1.wait()
        assert port
        if ready == waiting.Ready.R:
            with socket.create_connection(("127.0.0.1", port)):
                ev2.set()
        else:
            ev2.set()

    async def unblocker():
        # If test doesn't pass, wake up the socket again to avoid hanging forever
        if not await ev3.wait_timeout(0.5):
            assert port
            with socket.create_connection(("127.0.0.1", port)):
                pass

    t1 = spawn(writer)
    t2 = spawn(unblocker)
    try:
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
            s.listen(10)
            s.setblocking(False)
            ev1.set()
            await ev2.wait()
            t0 = time.time()
            r = await waitfn(tgen(wait, times=nevents), s.fileno())
            dt = time.time() - t0
            ev3.set()  # unblock the unblocker
            if check_timing(request):
                assert dt < 0.1
            assert r == ready
    finally:
        # await gather(t1)
        await gather(t1, t2)


@pytest.mark.slow
@pytest.mark.parametrize("event", ["W", "RW"])
@pytest.mark.parametrize("nevents", [1, 2])
@pytest.mark.parametrize("waitfn", waitfns)
async def test_wait_w(waitfn, event, nevents, request):
    # Test that wait functions handle waiting and returning state correctly
    waitfn = getattr(waiting, waitfn)
    wait = getattr(waiting.Wait, event)

    rs, ws = socket.socketpair()  # the w socket is already ready for writing
    rs.setblocking(False)
    ws.setblocking(False)
    with rs, ws:
        t0 = time.time()
        r = await waitfn(tgen(wait, times=nevents), ws.fileno(), 0.5)
        dt = time.time() - t0
        # Check timing and received waiting state
        assert r == waiting.Ready.W
        if check_timing(request):
            assert dt < 0.1


@skip_sync
@pytest.mark.parametrize("event", ["W", "RW"])
@pytest.mark.parametrize("ready", ["W", "RW"])
async def test_wait_w_no_loop(event, ready, monkeypatch):
    # A generator asking to write on a socket already writable is served
    # without touching the event loop: pipeline mode, hence executemany(), and
    # copy() go through that path at every command or buffer.
    import asyncio

    wait = getattr(waiting.Wait, event)
    loop = asyncio.get_running_loop()

    def no_loop(*args):
        pytest.fail("the event loop should not be used")

    monkeypatch.setattr(loop, "add_reader", no_loop)
    monkeypatch.setattr(loop, "add_writer", no_loop)

    rs, ws = socket.socketpair()  # the w socket is already ready for writing
    rs.setblocking(False)
    ws.setblocking(False)
    with rs, ws:
        if ready == "RW":
            rs.send(b"x")  # make the w socket ready for reading too
        r = await waiting.wait_async(tgen(wait, times=3), ws.fileno(), 0.5)
        # Only what the generator asked for is reported.
        assert r == getattr(waiting.Ready, ready) & wait


@skip_sync
@pytest.mark.parametrize(
    "readyfn",
    [
        "_ready_select",
        pytest.param(
            "_ready_poll", marks=pytest.mark.skipif("not hasattr(select, 'poll')")
        ),
        pytest.param(
            "_ready_c", marks=pytest.mark.skipif("psycopg.pq.__impl__ == 'python'")
        ),
    ],
)
@pytest.mark.parametrize(
    "wait, readable, expected",
    [
        ("R", False, "NONE"),
        ("W", False, "W"),
        ("RW", False, "W"),
        ("R", True, "R"),
        ("W", True, "W"),
        ("RW", True, "RW"),
    ],
)
async def test_ready(readyfn, wait, readable, expected):
    # Report what the socket is ready for now, among what was asked, without
    # waiting.
    ready = getattr(waiting, readyfn)
    rs, ws = socket.socketpair()  # the w socket is already ready for writing
    with rs, ws:
        if readable:
            rs.send(b"x")  # make the w socket ready for reading too
        t0 = time.monotonic()
        r = ready(ws.fileno(), getattr(waiting.Wait, wait))
        assert time.monotonic() - t0 < 0.1
        assert r == getattr(waiting.Ready, expected)


@skip_sync
@pytest.mark.parametrize("ncalls, nwaits", [(1, 50), (50, 0), (50, 1), (50, 2)])
async def test_wait_busy_yields(ncalls, nwaits):
    # A generator finding the socket always ready, such as executemany(), or
    # many calls finding it ready, such as copy.write() or execute() in
    # pipeline mode, must let other tasks run every MAX_BUSY_TIME, even when
    # the generator doesn't wait at all or ends on a skipped wait.
    import asyncio

    ticks = 0

    async def ticker():
        nonlocal ticks
        while True:
            ticks += 1
            await asyncio.sleep(0)

    def gen():
        time.sleep(0.001)  # work keeping the loop busy
        for _ in range(nwaits):
            yield waiting.Wait.W
            time.sleep(0.001)
        return 42

    rs, ws = socket.socketpair()
    rs.setblocking(False)
    ws.setblocking(False)
    with rs, ws:
        t = asyncio.ensure_future(ticker())
        try:
            for _ in range(ncalls):
                assert await waiting.wait_async(gen(), ws.fileno(), 0.5) == 42
        finally:
            t.cancel()
        # About 50ms of work: expect a tick every MAX_BUSY_TIME (5ms).
        assert ticks >= 3


@skip_sync
@pytest.mark.parametrize("ncalls, nwaits", [(1, 300), (300, 0), (300, 1)])
async def test_wait_not_busy_no_yield(ncalls, nwaits, monkeypatch):
    # Before MAX_BUSY_TIME, ready sockets and generators not blocking are
    # served without going through the event loop at all.
    import asyncio

    monkeypatch.setattr(waiting, "MAX_BUSY_TIME", float("inf"))
    ticks = 0

    async def ticker():
        nonlocal ticks
        while True:
            ticks += 1
            await asyncio.sleep(0)

    def gen():
        for _ in range(nwaits):
            yield waiting.Wait.W
        return 42

    rs, ws = socket.socketpair()
    rs.setblocking(False)
    ws.setblocking(False)
    with rs, ws:
        t = asyncio.ensure_future(ticker())
        try:
            for _ in range(ncalls):
                assert await waiting.wait_async(gen(), ws.fileno(), 0.5) == 42
        finally:
            t.cancel()
        assert ticks == 0


@pytest.mark.parametrize("waitfn", waitfns)
@pytest.mark.parametrize("interval", intervals)
async def test_wait(pgconn, waitfn, interval):
    waitfn = getattr(waiting, waitfn)

    pgconn.send_query(b"select 1")
    gen = generators.execute(pgconn)
    (res,) = await waitfn(gen, pgconn.socket, interval)
    assert res.status == ExecStatus.TUPLES_OK


@pytest.mark.parametrize("waitfn", waitfns)
async def test_wait_bad(pgconn, waitfn):
    waitfn = getattr(waiting, waitfn)

    pgconn.send_query(b"select 1")
    gen = generators.execute(pgconn)
    pgconn.finish()
    with pytest.raises(psycopg.OperationalError):
        await waitfn(gen, pgconn.socket)


@pytest.mark.slow
@pytest.mark.timing
@pytest.mark.parametrize("waitfn", waitfns)
async def test_wait_timeout(pgconn, waitfn):
    waitfn = getattr(waiting, waitfn)

    pgconn.send_query(b"select pg_sleep(0.5)")
    gen = generators.execute(pgconn)

    ts = [time.time()]

    def gen_wrapper():
        try:
            for x in gen:
                res = yield x
                ts.append(time.time())
                gen.send(res)
        except StopIteration as ex:
            return ex.value

    (res,) = await waitfn(gen_wrapper(), pgconn.socket, interval=0.1)
    assert res.status == ExecStatus.TUPLES_OK
    ds = [t1 - t0 for t0, t1 in zip(ts[:-1], ts[1:])]
    assert len(ds) >= 5
    for d in ds[:5]:
        assert d == pytest.approx(0.1, 0.05)


@pytest.mark.parametrize("waitfn", waitfns)
async def test_wait_with_timeout(pgconn, waitfn):
    waitfn = getattr(waiting, waitfn)

    pgconn.send_query(b"select 1")
    gen = generators.execute(pgconn)
    (res,) = await waitfn(gen, pgconn.socket, 0.1, timeout=2.0)
    assert res.status == ExecStatus.TUPLES_OK


@pytest.mark.slow
@pytest.mark.timing
@pytest.mark.parametrize("waitfn", waitfns)
async def test_wait_with_timeout_expired(pgconn, waitfn):
    waitfn = getattr(waiting, waitfn)

    pgconn.send_query(b"select pg_sleep(2)")
    gen = generators.execute(pgconn)
    t0 = time.time()
    with pytest.raises(psycopg.errors._WaitTimeout):
        await waitfn(gen, pgconn.socket, 0.1, timeout=0.25)
    dt = time.time() - t0
    assert dt == pytest.approx(0.25, abs=0.03)


@pytest.mark.slow
@pytest.mark.parametrize("waitfns", waitfns)
async def test_wait_no_busy_loop(pgconn, waitfns):
    waitfn = getattr(waiting, waitfns)

    pgconn.send_query(b"select pg_sleep(1)")
    gen = generators.execute(pgconn)
    ncalls = 0

    def gen_wrapper():
        nonlocal ncalls
        try:
            for x in gen:
                res = yield x
                ncalls += 1
                gen.send(res)
        except StopIteration as ex:
            return ex.value

    (res,) = await waitfn(gen_wrapper(), pgconn.socket, 0.3)
    assert res.status == ExecStatus.TUPLES_OK
    assert ncalls < 5


@pytest.mark.slow
@pytest.mark.skipif(
    "sys.platform == 'win32'", reason="win32 works ok, but FDs are mysterious"
)
@pytest.mark.parametrize("waitfn", waitfns)
async def test_wait_large_fd(dsn, waitfn):
    waitfn = getattr(waiting, waitfn)

    files = []
    try:
        try:
            for i in range(1100):
                files.append(open(__file__))
        except OSError:
            pytest.skip("can't open the number of files needed for the test")

        pgconn = psycopg.pq.PGconn.connect(dsn.encode())
        try:
            assert pgconn.socket > 1024
            pgconn.send_query(b"select 1")
            gen = generators.execute(pgconn)
            if waitfn.__name__ == "wait_select":
                with pytest.raises(ValueError):
                    await waitfn(gen, pgconn.socket)
            else:
                (res,) = await waitfn(gen, pgconn.socket)
                assert res.status == ExecStatus.TUPLES_OK
        finally:
            pgconn.finish()
    finally:
        for f in files:
            f.close()


@pytest.mark.slow
@pytest.mark.parametrize("waitfn", waitfns)
@pytest.mark.skipif(
    "sys.platform == 'win32'", reason="Windows doesn't see the fd closed."
)
async def test_socket_closed(dsn, waitfn, pgconn):
    waitfn = getattr(waiting, waitfn)

    async def closer():
        await asleep(0.5)
        pgconn.finish()

    t = spawn(closer)

    pgconn.send_query(b"select pg_sleep(2)")
    with pytest.raises(
        psycopg.OperationalError, match="connection socket closed"
    ) as ex:
        t0 = time.time()
        gen = generators.execute(pgconn)
        await waitfn(gen, pgconn.socket, 0.1)

    assert pgconn.status == ConnStatus.BAD
    assert isinstance(ex.value.__cause__, OSError)
    dt = time.time() - t0
    await gather(t)

    assert dt < 1.0


@pytest.mark.parametrize("waitfn", waitfns)
async def test_wait_remote_closed(proxy, aconn_cls, waitfn):
    waitfn = getattr(waiting, waitfn)
    proxy.start()
    async with await aconn_cls.connect(proxy.client_dsn, autocommit=True) as conn:
        conn.pgconn.send_query(b"select pg_sleep(10)")
        proxy.stop()
        with pytest.raises(psycopg.OperationalError):
            gen = generators.execute(conn.pgconn)
            await waitfn(gen, conn.pgconn.socket, 0.1)


async def test_remote_closed(proxy, aconn_cls, caplog):
    caplog.clear()
    proxy.start()
    async with await aconn_cls.connect(proxy.client_dsn) as conn:
        proxy.stop()
        with pytest.raises(psycopg.OperationalError):
            await conn.execute("select 1")

    assert not caplog.messages


@pytest.mark.parametrize("waitfn", waitfns)
async def test_wait_timeout_none_unsupported(waitfn):
    waitfn = getattr(waiting, waitfn)

    with pytest.raises(ValueError):
        await waitfn(tgen(waiting.Wait.R), 1, None)


def check_timing(request):
    """Return true if the test run requires to check timing

    Return false if the user has specified something like `pytest -m "not timing"

    Allow to run the tests to verify if the responses are correct but ignoring
    the timing, which on macOS and Windows in CI is very slow.
    """
    tokens = request.config.option.markexpr.split()
    if "timing" not in tokens:
        return True
    if (idx := tokens.index("timing")) > 0 and tokens[idx - 1] == "not":
        return False
    return True
