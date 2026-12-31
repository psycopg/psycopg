"""
Prepared statements tests
"""

import sys
import logging
import datetime as dt
from decimal import Decimal
from operator import itemgetter

import pytest

from psycopg import errors as e
from psycopg import pq
from psycopg.rows import namedtuple_row
from psycopg.pq._debug import PGconnDebug
from psycopg._preparing import PrepareManager


@pytest.mark.parametrize("value", [None, 0, 3, 5])
async def test_prepare_threshold_init(aconn_cls, dsn, value):
    async with await aconn_cls.connect(dsn, prepare_threshold=value) as conn:
        assert conn.prepare_threshold == value


@pytest.mark.parametrize("value, exctype", [(-2, ValueError), ("5", TypeError)])
async def test_prepare_threshold_bad(aconn_cls, dsn, value, exctype):
    with pytest.raises(exctype):
        await aconn_cls.connect(dsn, prepare_threshold=value)


async def test_prepare_threshold_default(aconn_cls, dsn):
    async with await aconn_cls.connect(dsn) as conn:
        # The database under test might be behind a PgBouncer
        want = PrepareManager.get_threshold(
            PrepareManager.DEFAULT_THRESHOLD, conn.pgconn
        )
        assert conn.prepare_threshold == want


@pytest.mark.parametrize("max_prepared", [0, 200])
@pytest.mark.parametrize("pool_mode", ["session", "transaction", "statement"])
async def test_prepare_threshold_pgbouncer(
    aconn_cls, pgbouncer, pool_mode, max_prepared
):
    if not (max_prepared or pgbouncer.reports_settings):
        pytest.skip("PgBouncer doesn't report its settings before 1.26")

    pgbouncer.change_setting("max_prepared_statements", max_prepared)
    dsn = pgbouncer.get_dsn(pool_mode)

    async with await aconn_cls.connect(dsn, autocommit=True) as conn:
        got = conn.prepare_threshold

    # Check what happens if several clients prepare statements anyway.
    conns = [
        await aconn_cls.connect(dsn, autocommit=True, prepare_threshold=0)
        for i in range(3)
    ]
    try:
        for i, conn in enumerate(conns):
            await conn.execute(f"select %s::int + {i}", [1])
    except (e.DuplicatePreparedStatement, e.InvalidSqlStatementName):
        works = False
    else:
        works = True
    finally:
        for conn in conns:
            await conn.close()

    # Prepared statements must be disabled only if they don't work.
    assert got == (5 if works else None)


@pytest.mark.pgbouncer_skip("prepared statements")
async def test_dont_prepare(aconn):
    cur = aconn.cursor()
    for i in range(10):
        await cur.execute("select %s::int", [i], prepare=False)

    stmts = await get_prepared_statements(aconn)
    assert len(stmts) == 0


@pytest.mark.pgbouncer_skip("prepared statements")
async def test_do_prepare(aconn):
    cur = aconn.cursor()
    await cur.execute("select %s::int", [10], prepare=True)
    stmts = await get_prepared_statements(aconn)
    assert len(stmts) == 1


@pytest.mark.pgbouncer_skip("prepared statements")
async def test_auto_prepare(aconn):
    res = []
    for i in range(10):
        await aconn.execute("select %s::int", [0])
        stmts = await get_prepared_statements(aconn)
        res.append(len(stmts))

    assert res == [0] * 5 + [1] * 5


@pytest.mark.pgbouncer_skip("prepared statements")
async def test_dont_prepare_conn(aconn):
    for i in range(10):
        await aconn.execute("select %s::int", [i], prepare=False)

    stmts = await get_prepared_statements(aconn)
    assert len(stmts) == 0


@pytest.mark.pgbouncer_skip("prepared statements")
async def test_do_prepare_conn(aconn):
    await aconn.execute("select %s::int", [10], prepare=True)
    stmts = await get_prepared_statements(aconn)
    assert len(stmts) == 1


@pytest.mark.pgbouncer_skip("prepared statements")
async def test_auto_prepare_conn(aconn):
    res = []
    for i in range(10):
        await aconn.execute("select %s", [0])
        stmts = await get_prepared_statements(aconn)
        res.append(len(stmts))

    assert res == [0] * 5 + [1] * 5


@pytest.mark.pgbouncer_skip("prepared statements")
async def test_prepare_disable(aconn):
    aconn.prepare_threshold = None
    res = []
    for i in range(10):
        await aconn.execute("select %s", [0])
        stmts = await get_prepared_statements(aconn)
        res.append(len(stmts))

    assert res == [0] * 10
    assert not aconn._prepared._names
    assert not aconn._prepared._counts


@pytest.mark.pgbouncer_skip("prepared statements")
async def test_no_prepare_multi(aconn):
    res = []
    for i in range(10):
        await aconn.execute("select 1; select 2")
        stmts = await get_prepared_statements(aconn)
        res.append(len(stmts))

    assert res == [0] * 10


@pytest.mark.pgbouncer_skip("prepared statements")
async def test_no_prepare_multi_with_drop(aconn):
    await aconn.execute("select 1", prepare=True)

    for i in range(10):
        await aconn.execute("drop table if exists noprep; create table noprep()")

    stmts = await get_prepared_statements(aconn)
    assert len(stmts) == 0


@pytest.mark.pgbouncer_skip("prepared statements")
async def test_no_prepare_error(aconn):
    await aconn.set_autocommit(True)
    for i in range(10):
        with pytest.raises(aconn.ProgrammingError):
            await aconn.execute("select wat")

    stmts = await get_prepared_statements(aconn)
    assert len(stmts) == 0


@pytest.mark.pgbouncer_skip("prepared statements")
@pytest.mark.parametrize("threshold", [0, 5])
async def test_deallocate_empty_query(aconn, threshold):
    aconn.prepare_threshold = threshold
    for i in range(10):
        await aconn.execute(";")
    await aconn.execute(";", prepare=True)

    assert not aconn._prepared._names
    stmts = await get_prepared_statements(aconn)
    assert len(stmts) == 0


@pytest.mark.pgbouncer_skip("prepared statements")
async def test_deallocate_failed_execution(aconn):
    await aconn.set_autocommit(True)
    aconn.prepare_threshold = 0
    for i in range(10):
        with pytest.raises(aconn.DataError):
            await aconn.execute("select 1 / 0")

    assert not aconn._prepared._names

    # The statements are deallocated after the first successful query.
    await aconn.execute("select 1", prepare=False)
    stmts = await get_prepared_statements(aconn)
    assert len(stmts) == 0


@pytest.mark.pgbouncer_skip("prepared statements")
async def test_deallocate_failed_execution_threshold(aconn):
    # A counted query failing when it crosses the threshold is deallocated
    # and its count starts again, as it happens with prepare=True.
    await aconn.set_autocommit(True)
    aconn.prepare_threshold = 2
    for i in range(2):
        await aconn.execute("select 10 / %s::int", [1])

    with pytest.raises(aconn.DataError):
        await aconn.execute("select 10 / %s::int", [0])

    assert not aconn._prepared._names
    assert not aconn._prepared._counts

    res = []
    for i in range(3):
        await aconn.execute("select 10 / %s::int", [1])
        stmts = await get_prepared_statements(aconn)
        res.append(len(stmts))

    assert res == [0, 0, 1]


@pytest.mark.pgbouncer_skip("prepared statements")
async def test_deallocate_failed_execution_rollback(aconn):
    aconn.prepare_threshold = 0
    with pytest.raises(aconn.DataError):
        await aconn.execute("select 1 / 0")
    await aconn.rollback()

    assert not aconn._prepared._names
    stmts = await get_prepared_statements(aconn)
    assert len(stmts) == 0


@pytest.mark.pgbouncer_skip("prepared statements")
@pytest.mark.parametrize(
    "query",
    [
        "create table test_no_prepare ()",
        pytest.param("notify foo, 'bar'", marks=pytest.mark.crdb_skip("notify")),
        "set timezone = utc",
        "select num from prepared_test",
        "insert into prepared_test (num) values (1)",
        "update prepared_test set num = num * 2",
        "delete from prepared_test where num > 10",
    ],
)
async def test_misc_statement(aconn, query):
    await aconn.execute("create table prepared_test (num int)", prepare=False)
    aconn.prepare_threshold = 0
    await aconn.execute(query)
    stmts = await get_prepared_statements(aconn)
    assert len(stmts) == 1


@pytest.mark.pgbouncer_skip("prepared statements")
async def test_params_types(aconn):
    await aconn.execute(
        "select %s, %s, %s",
        [dt.date(2020, 12, 10), 42, Decimal(42)],
        prepare=True,
    )
    stmts = await get_prepared_statements(aconn)
    want = [stmt.parameter_types for stmt in stmts]
    assert want == [["date", "smallint", "numeric"]]


@pytest.mark.pgbouncer_skip("prepared statements")
async def test_evict_lru(aconn):
    aconn.prepared_max = 5
    for i in range(10):
        await aconn.execute("select 'a'")
        await aconn.execute(f"select {i}")

    assert len(aconn._prepared._names) == 1
    assert aconn._prepared._names[b"select 'a'", ()] == b"_pg3_0"
    for i in [9, 8, 7, 6]:
        assert aconn._prepared._counts[f"select {i}".encode(), ()] == 1

    stmts = await get_prepared_statements(aconn)
    assert len(stmts) == 1
    assert stmts[0].statement == "select 'a'"


@pytest.mark.pgbouncer_skip("prepared statements")
async def test_evict_lru_deallocate(aconn):
    aconn.prepared_max = 5
    aconn.prepare_threshold = 0
    for i in range(10):
        await aconn.execute("select 'a'")
        await aconn.execute(f"select {i}")

    assert len(aconn._prepared._names) == 5
    for j in [9, 8, 7, 6, "'a'"]:
        name = aconn._prepared._names[f"select {j}".encode(), ()]
        assert name.startswith(b"_pg3_")

    stmts = await get_prepared_statements(aconn)
    stmts.sort(key=lambda rec: rec.prepare_time)
    got = [stmt.statement for stmt in stmts]
    assert got == [f"select {i}" for i in ["'a'", 6, 7, 8, 9]]


@pytest.mark.pgbouncer_skip("prepare")
@pytest.mark.skipif(pq.__impl__ != "python", reason="Python-only debug conn")
async def test_deallocate_or_close(aconn, caplog):
    aconn.pgconn = PGconnDebug(aconn.pgconn)
    caplog.set_level(logging.INFO, logger="psycopg.debug")

    await aconn.set_autocommit(True)
    aconn.prepare_threshold = 0
    aconn.prepared_max = 1

    await aconn.execute("select 1::bigint")
    await aconn.execute("select 1::text")

    msgs = "\n".join(rec.message for rec in caplog.records)
    if pq.__build_version__ >= 170000:
        assert "PGconn.send_close_prepared" in msgs
        assert "DEALLOCATE" not in msgs
    else:
        assert "PGconn.send_close_prepared" not in msgs
        assert "DEALLOCATE" in msgs


def test_prepared_max_none(conn):
    conn.prepared_max = 42
    assert conn.prepared_max == 42
    assert conn._prepared.prepared_max == 42

    conn.prepared_max = None
    assert conn._prepared.prepared_max == sys.maxsize
    assert conn.prepared_max is None

    conn.prepared_max = 0
    assert conn._prepared.prepared_max == 0
    assert conn.prepared_max == 0

    conn.prepared_max = 24
    assert conn.prepared_max == 24
    assert conn._prepared.prepared_max == 24


@pytest.mark.pgbouncer_skip("prepared statements")
async def test_different_types(aconn):
    aconn.prepare_threshold = 0
    await aconn.execute("select %s", [None])
    await aconn.execute("select %s", [dt.date(2000, 1, 1)])
    await aconn.execute("select %s", [42])
    await aconn.execute("select %s", [41])
    await aconn.execute("select %s", [dt.date(2000, 1, 2)])

    stmts = await get_prepared_statements(aconn)
    stmts.sort(key=lambda rec: rec.prepare_time)
    got = [stmt.parameter_types for stmt in stmts]
    assert got == [["text"], ["date"], ["smallint"]]


@pytest.mark.pgbouncer_skip("prepared statements")
async def test_untyped_json(aconn):
    aconn.prepare_threshold = 1
    await aconn.execute("create table testjson(data jsonb)")
    for i in range(2):
        await aconn.execute("insert into testjson (data) values (%s)", ["{}"])

    stmts = await get_prepared_statements(aconn)
    got = [stmt.parameter_types for stmt in stmts]
    assert got == [["jsonb"]]


@pytest.mark.pgbouncer_skip("prepared statements")
@pytest.mark.parametrize(
    "pipeline", [False, pytest.param(True, marks=pytest.mark.pipeline)]
)
@pytest.mark.parametrize("nstmts", [1, 5])
async def test_clear_close(aconn, nstmts, pipeline):
    # Clearing the cache only affects the statements prepared by Psycopg,
    # because DEALLOCATE pins the RDS Proxy sessions (ticket #1105).
    await aconn.set_autocommit(True)
    await aconn.execute("PREPARE foo AS select 1")

    async with aconn.transaction(force_rollback=True):
        for i in range(nstmts):
            await aconn.execute(f"select {i}", prepare=True)
        if pipeline:
            # Clear the cache in the pipeline
            async with aconn.pipeline():
                await aconn.execute("savepoint sp")
                await aconn.execute("rollback to sp")
                await aconn.execute("select 'x'", prepare=True)
    assert not aconn._prepared._names
    assert aconn.pgconn.pipeline_status == pq.PipelineStatus.OFF

    got = [stmt.name for stmt in await get_prepared_statements(aconn)]
    assert got == (["foo"] if pq.__build_version__ >= 170000 else [])

    await aconn.execute("select 0", prepare=True)


@pytest.mark.pgbouncer_skip("prepare")
@pytest.mark.skipif(pq.__impl__ != "python", reason="Python-only debug conn")
async def test_clear_no_deallocate(aconn, caplog):
    aconn.pgconn = PGconnDebug(aconn.pgconn)
    caplog.set_level(logging.INFO, logger="psycopg.debug")

    for i in range(3):
        await aconn.execute(f"select {i}", prepare=True)
    await aconn.rollback()

    msgs = [rec.message for rec in caplog.records]
    closed = [msg for msg in msgs if "PGconn.send_close_prepared" in msg]
    if pq.__build_version__ >= 170000:
        assert len(closed) == 3
        assert not any("DEALLOCATE" in msg for msg in msgs)
    else:
        assert not closed
        assert any("DEALLOCATE ALL" in msg for msg in msgs)


@pytest.mark.pgbouncer_skip("prepared statements")
async def test_change_type_execute(aconn):
    aconn.prepare_threshold = 0
    for i in range(3):
        await aconn.execute("CREATE TYPE prepenum AS ENUM ('foo', 'bar', 'baz')")
        await aconn.execute("CREATE TABLE preptable(id integer, bar prepenum[])")
        await aconn.cursor().execute(
            "INSERT INTO preptable (bar) VALUES (%(enum_col)s::prepenum[])",
            {"enum_col": ["foo"]},
        )
        await aconn.rollback()


@pytest.mark.pgbouncer_skip("prepared statements")
async def test_change_type_executemany(aconn):
    for i in range(3):
        await aconn.execute("CREATE TYPE prepenum AS ENUM ('foo', 'bar', 'baz')")
        await aconn.execute("CREATE TABLE preptable(id integer, bar prepenum[])")
        await aconn.cursor().executemany(
            "INSERT INTO preptable (bar) VALUES (%(enum_col)s::prepenum[])",
            [{"enum_col": ["foo"]}, {"enum_col": ["foo", "bar"]}],
        )
        await aconn.rollback()


@pytest.mark.pgbouncer_skip("prepared statements")
@pytest.mark.crdb("skip", reason="can't re-create a type")
async def test_change_type(aconn):
    aconn.prepare_threshold = 0
    await aconn.execute("CREATE TYPE prepenum AS ENUM ('foo', 'bar', 'baz')")
    await aconn.execute("CREATE TABLE preptable(id integer, bar prepenum[])")
    await aconn.cursor().execute(
        "INSERT INTO preptable (bar) VALUES (%(enum_col)s::prepenum[])",
        {"enum_col": ["foo"]},
    )
    await aconn.execute("DROP TABLE preptable")
    await aconn.execute("DROP TYPE prepenum")
    await aconn.execute("CREATE TYPE prepenum AS ENUM ('foo', 'bar', 'baz')")
    await aconn.execute("CREATE TABLE preptable(id integer, bar prepenum[])")
    await aconn.cursor().execute(
        "INSERT INTO preptable (bar) VALUES (%(enum_col)s::prepenum[])",
        {"enum_col": ["foo"]},
    )

    stmts = await get_prepared_statements(aconn)
    assert len(stmts) == 3


@pytest.mark.pgbouncer_skip("prepared statements")
async def test_change_type_savepoint(aconn):
    aconn.prepare_threshold = 0
    async with aconn.transaction():
        for i in range(3):
            with pytest.raises(ZeroDivisionError):
                async with aconn.transaction():
                    await aconn.execute(
                        "CREATE TYPE prepenum AS ENUM ('foo', 'bar', 'baz')"
                    )
                    await aconn.execute(
                        "CREATE TABLE preptable(id integer, bar prepenum[])"
                    )
                    await aconn.cursor().execute(
                        "INSERT INTO preptable (bar) VALUES (%(enum_col)s::prepenum[])",
                        {"enum_col": ["foo"]},
                    )
                    raise ZeroDivisionError()


@pytest.mark.pgbouncer_skip("prepared statements")
async def test_alter_table_clears_state(aconn):
    aconn.prepare_threshold = 0
    await aconn.execute("DROP TABLE IF EXISTS testalter")
    await aconn.execute("CREATE TABLE testalter (id serial primary key, data text)")
    await aconn.execute("INSERT INTO testalter (data) values (%s)", ["foo"])
    cur = await aconn.execute("SELECT * from testalter ORDER BY id")
    assert list(map(itemgetter(1), await cur.fetchall())) == ["foo"]
    await aconn.execute("ALTER TABLE testalter ADD data2 text")
    await aconn.execute("INSERT INTO testalter (data) values (%s)", ["bar"])
    cur = await aconn.execute("SELECT * from testalter ORDER BY id")
    assert list(map(itemgetter(1), await cur.fetchall())) == ["foo", "bar"]


@pytest.mark.pgbouncer_skip("prepare")
@pytest.mark.parametrize("stmt", ["DEALLOCATE ALL", "DISCARD ALL"])
async def test_discarding_statements(aconn, stmt):
    await aconn.set_autocommit(True)
    aconn.prepare_threshold = 0
    await aconn.execute("DROP TABLE IF EXISTS testdisc")
    await aconn.execute("CREATE TABLE testdisc (id serial primary key, data text)")
    await aconn.execute("INSERT INTO testdisc (data) values (%s)", ["foo"])
    assert aconn._prepared._names
    await aconn.execute(stmt)
    assert not aconn._prepared._names
    await aconn.execute("INSERT INTO testdisc (data) values (%s)", ["bar"])


@pytest.mark.pgbouncer_skip("prepare")
@pytest.mark.parametrize("stmt", ["DEALLOCATE ALL", "DISCARD ALL"])
@pytest.mark.parametrize("prepare", [None, True, False])
async def test_discarding_statements_repeated(aconn, stmt, prepare):
    # The statement must clear the cache even if it was already executed,
    # whether it is counted, prepared, or never to be prepared.
    await aconn.set_autocommit(True)
    aconn.prepare_threshold = 2
    for i in range(4):
        await aconn.execute(stmt, prepare=prepare)
        cur = await aconn.execute("select %s::int", [i], prepare=True)
        assert await cur.fetchone() == (i,)
        assert aconn._prepared._names


@pytest.mark.pgbouncer_skip("prepared statements")
async def test_rollback_to_savepoint_repeated(aconn):
    aconn.prepare_threshold = 5
    await aconn.execute("SAVEPOINT sp")
    for i in range(4):
        await aconn.execute("ROLLBACK TO SAVEPOINT sp")
        assert not aconn._prepared._names
        await aconn.execute("select %s::int", [i], prepare=True)
        assert aconn._prepared._names


@pytest.mark.pgbouncer_skip("prepared statements")
@pytest.mark.parametrize("stmt", ["DISCARD SEQUENCES", "DEALLOCATE foo"])
async def test_non_discarding_statements(aconn, stmt):
    await aconn.set_autocommit(True)
    aconn.prepare_threshold = 0
    await aconn.execute("DROP TABLE IF EXISTS testdisc")
    await aconn.execute("CREATE TABLE testdisc (id serial primary key, data text)")
    await aconn.execute("PREPARE foo AS select 1")
    await aconn.execute("INSERT INTO testdisc (data) values (%s)", ["foo"])
    assert aconn._prepared._names
    await aconn.execute(stmt)
    assert aconn._prepared._names
    await aconn.execute("INSERT INTO testdisc (data) values (%s)", ["bar"])


@pytest.mark.parametrize("max_prepared", [0, 200])
async def test_many_clients(aconn_cls, pgbouncer, max_prepared):
    # The clients of PgBouncer share the server processes: the statements
    # prepared by a client must not clash with the others.
    if not (max_prepared or pgbouncer.reports_settings):
        pytest.skip("PgBouncer doesn't report its settings before 1.26")

    pgbouncer.change_setting("max_prepared_statements", max_prepared)
    dsn = pgbouncer.get_dsn("transaction")
    conns = [await aconn_cls.connect(dsn, autocommit=True) for i in range(5)]
    try:
        for i in range(10):
            for j, conn in enumerate(conns):
                # Every client gives the same name to a different statement.
                cur = await conn.execute(f"select %s::int + {j}", [i])
                assert await cur.fetchone() == (i + j,)

        for j, conn in enumerate(conns):
            cur = conn.cursor()
            await cur.executemany(f"select %s::int * {j}", [(1,), (2,)], returning=True)
            assert await cur.fetchone() == (j,)
            # Close the statements prepared, and prepare them again.
            conn.prepared_max = 0
            for i in range(10):
                cur = await conn.execute(f"select %s::int - {j}", [i])
                assert await cur.fetchone() == (i - j,)
    finally:
        for conn in conns:
            await conn.close()


async def get_prepared_statements(aconn):
    cur = aconn.cursor(row_factory=namedtuple_row)
    # CRDB has 'PREPARE name AS' in the statement.
    await cur.execute(
        """
select name,
    regexp_replace(statement, 'prepare _pg3_\\d+ as ', '', 'i') as statement,
    prepare_time,
    parameter_types
from pg_prepared_statements
where name != ''
        """,
        prepare=False,
    )
    return await cur.fetchall()
